use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    model::Point,
    timeline::FollowerId,
};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ack {
    pub follower: FollowerId,
    pub durable: Point,
    pub applied: Point,
}

impl Ack {
    pub fn validate(&self) -> Result<()> {
        self.applied.require_timeline(&self.durable.timeline)?;
        if self.applied.lsn > self.durable.lsn
            || (self.applied.lsn == self.durable.lsn && self.applied != self.durable)
        {
            return Err(Error::Conflict(
                "apply ACK cannot exceed or disagree with durable ACK".into(),
            ));
        }
        Ok(())
    }

    fn dominates(&self, previous: &Self) -> bool {
        self.durable.lsn >= previous.durable.lsn && self.applied.lsn >= previous.applied.lsn
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-ACK-v1\n{}\n{}\n{}\n",
            self.follower,
            codec::point_fields(&self.durable),
            codec::point_fields(&self.applied)
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-ACK-v1")?;
        let record = Self {
            follower: FollowerId::new(lines.take()?)?,
            durable: codec::tuple_point(lines.row()?)?,
            applied: codec::tuple_point(lines.row()?)?,
        };
        lines.finish()?;
        record.validate()?;
        Ok(record)
    }
}

pub struct AckBook {
    directory: PathBuf,
    records: BTreeMap<FollowerId, Ack>,
}

impl AckBook {
    pub fn create(directory: &Path) -> Result<()> {
        disk::make_dir(directory)
    }

    pub fn open(directory: &Path, verify: impl Fn(&Point) -> Result<()>) -> Result<Self> {
        let mut result = Self {
            directory: directory.to_path_buf(),
            records: BTreeMap::new(),
        };
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with(".part-") {
                continue;
            }
            let record = Ack::decode(&disk::read(&entry.path(), 2048)?)?;
            if !entry.file_type()?.is_file()
                || name.to_string_lossy() != format!("{}.ack", record.follower)
            {
                return Err(Error::Corrupt("ACK file has the wrong name".into()));
            }
            verify(&record.durable)?;
            verify(&record.applied)?;
            result.records.insert(record.follower.clone(), record);
        }
        Ok(result)
    }

    pub fn persist(&mut self, record: Ack) -> Result<Ack> {
        if let Some(previous) = self.records.get(&record.follower) {
            if previous == &record {
                return Ok(record);
            }
            if !record.dominates(previous) {
                return Err(Error::Conflict(
                    "ACK would move a cumulative frontier backwards".into(),
                ));
            }
        }
        disk::replace(
            &self.directory.join(format!("{}.ack", record.follower)),
            &record.encode(),
        )?;
        self.records.insert(record.follower.clone(), record.clone());
        Ok(record)
    }

    pub fn get(&self, follower: &FollowerId) -> Option<&Ack> {
        self.records.get(follower)
    }

    /// Every known cumulative receipt keyed by its distinct follower id.
    /// Iterating this map is what makes duplicate connections from one
    /// follower count as a single confirmation.
    pub fn iter(&self) -> impl Iterator<Item = (&FollowerId, &Ack)> {
        self.records.iter()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}
