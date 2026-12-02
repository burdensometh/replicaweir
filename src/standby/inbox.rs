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

/// Gap-tolerant replica inbox.
///
/// Every received batch is persisted as its own immutable file named by LSN,
/// even when earlier LSNs are still missing. `head` only advances across the
/// contiguous prefix starting at the seed point; batches beyond the first gap
/// are retained in `held` and join the prefix automatically once the gap is
/// filled. Cumulative progress therefore never reports past a missing batch.
#[derive(Debug)]
pub struct Inbox {
    directory: PathBuf,
    base: Point,
    /// Point of the longest contiguous prefix (the durable point).
    head: Point,
    /// Batches that extend the contiguous prefix, keyed by LSN.
    prefix: BTreeMap<Lsn, Point>,
    /// Retained batches past the first gap, keyed by LSN.
    held: BTreeMap<Lsn, Point>,
    reads: Cell<u64>,
}

impl Inbox {
    pub fn create(directory: &Path) -> Result<()> {
        disk::make_dir(directory)
    }

    pub fn open(directory: &Path, base: &Point) -> Result<Self> {
        let mut stored = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(Error::Corrupt("non-UTF-8 inbox filename".into()));
            };
            if name.starts_with(".part-") {
                continue;
            }
            let lsn = parse_name(name)?;
            if !entry.file_type()?.is_file() || stored.insert(lsn, entry.path()).is_some() {
                return Err(Error::Corrupt(format!("invalid inbox entry {name}")));
            }
        }
        let mut inbox = Self {
            directory: directory.to_path_buf(),
            base: base.clone(),
            head: base.clone(),
            prefix: BTreeMap::new(),
            held: BTreeMap::new(),
            reads: Cell::new(0),
        };
        // Files are admitted in LSN order. A batch whose predecessor is still
        // missing is held without chain linkage until the gap closes; batches
        // inside the contiguous prefix must link the chain exactly.
        for (lsn, path) in stored {
            let batch = read_batch(&path)?;
            if lsn != batch.point.lsn {
                return Err(Error::Corrupt(format!(
                    "inbox filename disagrees with {}",
                    batch.point
                )));
            }
            batch.point.require_timeline(&base.timeline)?;
            if lsn == inbox.head.next_lsn()? {
                batch.follows(&inbox.head)?;
                inbox.head = batch.point.clone();
                inbox.prefix.insert(lsn, batch.point);
            } else if lsn > inbox.head.lsn {
                // A gap separates this file from the contiguous prefix. Its
                // chain can only be verified once every predecessor arrives.
                inbox.held.insert(lsn, batch.point);
            } else {
                return Err(Error::Corrupt(format!(
                    "inbox file {lsn} falls behind the durable prefix"
                )));
            }
        }
        Ok(inbox)
    }

    pub fn head(&self) -> &Point {
        &self.head
    }

    /// Number of retained batches that sit beyond an unfilled gap and are
    /// therefore not part of the durable prefix.
    pub fn held_count(&self) -> usize {
        self.held.len()
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        if lsn == self.base.lsn {
            return Ok(&self.base);
        }
        self.prefix
            .get(&lsn)
            .ok_or_else(|| Error::Scope(self.missing(lsn)))
    }

    fn missing(&self, lsn: Lsn) -> String {
        format!(
            "point {lsn} is outside the contiguous durable prefix {}..={}",
            self.base.lsn, self.head.lsn
        )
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
        let expected = self.point(lsn)?;
        let batch = self.read_any(lsn)?;
        if &batch.point != expected {
            return Err(Error::Corrupt(format!("stored identity changed at {lsn}")));
        }
        Ok(batch)
    }

    /// Read a retained batch whether it belongs to the prefix or is held.
    fn read_any(&self, lsn: Lsn) -> Result<Batch> {
        let expected = self
            .lookup(lsn)
            .ok_or_else(|| Error::Scope(self.missing(lsn)))?;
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

    /// Persist a batch. Returns `true` when a new file was stored and `false`
    /// when the exact same batch was already durable. A different payload at an
    /// already retained LSN is reported as a conflict.
    pub fn store(&mut self, batch: &Batch) -> Result<bool> {
        batch.point.require_timeline(&self.base.timeline)?;
        if batch.point.lsn <= self.base.lsn {
            return Err(Error::Scope(
                "received batch is at or below the seed".into(),
            ));
        }
        if let Some(existing) = self.lookup(batch.point.lsn) {
            return if existing == &batch.point {
                // Same point identity. Compare the whole record so a re-send
                // with different contents cannot silently replace the batch.
                if read_batch(&self.directory.join(batch_name(batch.point.lsn)))? != *batch {
                    return Err(Error::Conflict(format!(
                        "conflicting repeat of retained batch at {}",
                        batch.point.lsn
                    )));
                }
                Ok(false)
            } else {
                Err(Error::Conflict(format!(
                    "conflicting batch identity at {}",
                    batch.point.lsn
                )))
            };
        }
        let data = batch.encode();
        if Batch::decode(&data)? != *batch {
            return Err(Error::Invalid("batch cannot round trip".into()));
        }
        disk::publish(&self.directory.join(batch_name(batch.point.lsn)), &data)?;
        self.admit(batch)
    }

    fn lookup(&self, lsn: Lsn) -> Option<&Point> {
        self.prefix.get(&lsn).or_else(|| self.held.get(&lsn))
    }

    /// Fold a freshly stored batch into the prefix when it links, otherwise
    /// park it in the held map and cascade any held run that now connects.
    fn admit(&mut self, batch: &Batch) -> Result<bool> {
        let lsn = batch.point.lsn;
        if lsn == self.head.next_lsn()? {
            batch.follows(&self.head)?;
            self.head = batch.point.clone();
            self.prefix.insert(lsn, batch.point.clone());
            self.cascade()?;
        } else if lsn > self.head.lsn {
            self.held.insert(lsn, batch.point.clone());
        } else {
            return Err(Error::Corrupt(format!(
                "new inbox batch {lsn} precedes the durable prefix"
            )));
        }
        Ok(true)
    }

    /// Move held batches onto the prefix while their LSNs and chains connect.
    fn cascade(&mut self) -> Result<()> {
        while let Some(point) = self.held.get(&self.head.next_lsn()?).cloned() {
            let lsn = self.head.next_lsn()?;
            let batch = self.read_any(lsn)?;
            debug_assert_eq!(batch.point, point);
            batch.follows(&self.head)?;
            self.held.remove(&lsn);
            self.prefix.insert(lsn, batch.point.clone());
            self.head = batch.point;
        }
        Ok(())
    }

    /// Replay retained prefix batches through `to` onto `view`.
    pub fn replay(&self, mut view: Snapshot, to: Lsn) -> Result<Snapshot> {
        self.verify(&view.point)?;
        self.point(to)?;
        if to < view.point.lsn {
            return Err(Error::Scope("replay cannot move backwards".into()));
        }
        for (&lsn, _) in self.prefix.range((
            std::ops::Bound::Excluded(view.point.lsn),
            std::ops::Bound::Included(to),
        )) {
            view.advance(&self.read(lsn)?)?;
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
        .ok_or_else(|| Error::Corrupt(format!("unexpected inbox file {name}")))?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Corrupt(format!("invalid inbox filename {name}")));
    }
    let lsn = crate::codec::number(digits, "inbox LSN")?;
    if lsn == 0 {
        return Err(Error::Corrupt("inbox cannot store an origin batch".into()));
    }
    Ok(lsn)
}
