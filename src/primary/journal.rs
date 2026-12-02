use crate::{
    Error, Result, disk,
    model::{Batch, Lsn, MAX_BATCH_BYTES, Point, Snapshot},
};
use std::{
    cell::Cell,
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

const EXTENSION: &str = ".batch";
pub const MAX_WINDOW_ENTRIES: usize = 15;

#[derive(Debug)]
pub struct Journal {
    directory: PathBuf,
    base: Point,
    points: BTreeMap<Lsn, Point>,
    reads: Cell<u64>,
}

impl Journal {
    pub fn create(directory: &Path) -> Result<()> {
        disk::make_dir(directory)
    }

    pub fn open(directory: &Path, base: &Point) -> Result<Self> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(Error::Corrupt("non-UTF-8 journal filename".into()));
            };
            if name.starts_with(".part-") {
                continue;
            }
            let lsn = parse_name(name)?;
            if !entry.file_type()?.is_file() || files.insert(lsn, entry.path()).is_some() {
                return Err(Error::Corrupt(format!("invalid journal entry {name}")));
            }
        }
        let mut result = Self {
            directory: directory.to_path_buf(),
            base: base.clone(),
            points: BTreeMap::new(),
            reads: Cell::new(0),
        };
        for (lsn, path) in files {
            let batch = read_batch(&path)?;
            if lsn != batch.point.lsn {
                return Err(Error::Corrupt(format!(
                    "journal filename disagrees with {}",
                    batch.point
                )));
            }
            batch.follows(result.head())?;
            result.points.insert(lsn, batch.point);
        }
        Ok(result)
    }

    pub fn base(&self) -> &Point {
        &self.base
    }

    pub fn head(&self) -> &Point {
        self.points
            .last_key_value()
            .map_or(&self.base, |(_, point)| point)
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        if lsn == self.base.lsn {
            return Ok(&self.base);
        }
        self.points.get(&lsn).ok_or_else(|| {
            Error::Scope(format!(
                "point {lsn} is outside retained range {}..={}",
                self.base.lsn,
                self.head().lsn
            ))
        })
    }

    pub fn verify(&self, point: &Point) -> Result<()> {
        point.require_timeline(&self.base.timeline)?;
        let known = self.point(point.lsn)?;
        if point != known {
            return Err(Error::Conflict(format!("chain disagrees at {}", point.lsn)));
        }
        Ok(())
    }

    pub fn read(&self, lsn: Lsn) -> Result<Batch> {
        let expected = self.points.get(&lsn).ok_or_else(|| {
            Error::Scope(format!(
                "no retained batch at {lsn}; base {}, head {}",
                self.base.lsn,
                self.head().lsn
            ))
        })?;
        let path = self.directory.join(batch_name(lsn));
        self.reads.set(self.reads.get().saturating_add(1));
        let batch = read_batch(&path)?;
        if &batch.point != expected {
            return Err(Error::Corrupt(format!("stored identity changed at {lsn}")));
        }
        Ok(batch)
    }

    pub fn read_count(&self) -> u64 {
        self.reads.get()
    }

    pub fn append(&mut self, batch: &Batch) -> Result<()> {
        batch.follows(self.head())?;
        let data = batch.encode();
        if Batch::decode(&data)? != *batch {
            return Err(Error::Invalid("batch cannot round trip".into()));
        }
        disk::publish(&self.directory.join(batch_name(batch.point.lsn)), &data)?;
        self.points.insert(batch.point.lsn, batch.point.clone());
        Ok(())
    }

    pub fn between(&self, after: &Point, through: Lsn, max_entries: usize) -> Result<Vec<Batch>> {
        self.verify(after)?;
        if through < after.lsn || through > self.head().lsn {
            return Err(Error::Scope(format!(
                "invalid journal interval {}..={through}",
                after.lsn
            )));
        }
        if !(1..=MAX_WINDOW_ENTRIES).contains(&max_entries) {
            return Err(Error::Invalid(format!(
                "window must have 1..={MAX_WINDOW_ENTRIES} entries"
            )));
        }
        self.points
            .range((
                std::ops::Bound::Excluded(after.lsn),
                std::ops::Bound::Included(through),
            ))
            .take(max_entries)
            .map(|(&lsn, _)| self.read(lsn))
            .collect()
    }

    pub fn replay(&self, view: Snapshot, to: Lsn) -> Result<Snapshot> {
        self.replay_scoped(view, to, None)
    }

    /// Rebuild a view through `to`. When `coverage` is supplied, mutations on
    /// keys outside the interval are skipped while every batch still advances
    /// the history point, so a fully off-range batch moves the frontier too.
    pub fn replay_scoped(
        &self,
        mut view: Snapshot,
        to: Lsn,
        coverage: Option<&crate::standby::Coverage>,
    ) -> Result<Snapshot> {
        self.verify(&view.point)?;
        self.point(to)?;
        if to < view.point.lsn {
            return Err(Error::Scope("replay cannot move backwards".into()));
        }
        for (&lsn, _) in self.points.range((
            std::ops::Bound::Excluded(view.point.lsn),
            std::ops::Bound::Included(to),
        )) {
            let batch = self.read(lsn)?;
            if let Some(coverage) = coverage {
                for operation in &batch.operations {
                    if coverage.contains(operation.key()) {
                        operation.apply(&mut view.rows);
                    }
                }
                view.point = batch.point;
            } else {
                view.advance(&batch)?;
            }
        }
        Ok(view)
    }
}

fn read_batch(path: &Path) -> Result<Batch> {
    Batch::decode(&disk::read(path, MAX_BATCH_BYTES)?)
}

fn batch_name(lsn: Lsn) -> String {
    format!("{lsn:020}{EXTENSION}")
}

fn parse_name(name: &str) -> Result<Lsn> {
    let digits = name
        .strip_suffix(EXTENSION)
        .ok_or_else(|| Error::Corrupt(format!("unexpected journal file {name}")))?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Corrupt(format!("invalid journal filename {name}")));
    }
    let lsn = crate::codec::number(digits, "journal LSN")?;
    if lsn == 0 {
        return Err(Error::Corrupt(
            "journal cannot store an origin batch".into(),
        ));
    }
    Ok(lsn)
}
