pub mod ack;
pub mod journal;

use crate::{
    Error, Result, disk,
    model::{self, Batch, Lsn, Mutation, Point, Snapshot, TimelineId},
    seed,
    timeline::{FollowerId, Handoff, Lineage},
};
use ack::{Ack, AckBook};
use journal::Journal;
use std::path::{Path, PathBuf};

pub struct Primary {
    root: PathBuf,
    lineage: Lineage,
    log: Journal,
    current: Snapshot,
    acks: AckBook,
    fence: Option<Handoff>,
    _lock: disk::WriterLock,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrimaryStatus {
    pub head: Point,
    pub base: Point,
    pub lineage: Lineage,
    pub fenced: bool,
}

impl Primary {
    pub fn create(root: &Path, timeline: TimelineId) -> Result<()> {
        let lineage = Lineage::root(timeline.clone());
        Self::initialize(root, &lineage, &Snapshot::empty(timeline))
    }

    pub(crate) fn initialize(root: &Path, lineage: &Lineage, snapshot: &Snapshot) -> Result<()> {
        if snapshot.point != lineage.base() {
            return Err(Error::Conflict(
                "primary base does not match timeline lineage".into(),
            ));
        }
        disk::stage_directory(root, |stage| {
            disk::publish(&stage.join("timeline.v1"), &lineage.encode())?;
            Journal::create(&stage.join("wal"))?;
            AckBook::create(&stage.join("acks"))?;
            seed::write(&stage.join("base"), snapshot, seed::DEFAULT_CHUNK_ROWS)?;
            Ok(())
        })
    }

    pub fn open(root: &Path) -> Result<Self> {
        let lineage = read_lineage(root)?;
        if lineage.parent.is_some() {
            let parent = root
                .parent()
                .ok_or_else(|| Error::Conflict("child primary requires its node root".into()))?;
            let canonical = std::fs::canonicalize(root)?;
            if std::fs::canonicalize(crate::timeline::primary_path(parent)?)? != canonical {
                return Err(Error::Conflict(
                    "child primary is outside its published node root".into(),
                ));
            }
        }
        Self::open_prepared(root)
    }

    pub(crate) fn open_prepared(root: &Path) -> Result<Self> {
        let lock = disk::WriterLock::acquire(root)?;
        let lineage = read_lineage(root)?;
        let base = seed::load(&root.join("base"))?;
        if base.point != lineage.base() || (lineage.parent.is_none() && !base.rows.is_empty()) {
            return Err(Error::Corrupt("primary base does not match lineage".into()));
        }
        let log = Journal::open(&root.join("wal"), &base.point)?;
        let current = log.replay(base, log.head().lsn)?;
        let acks = AckBook::open(&root.join("acks"), |point| log.verify(point))?;
        let fence = disk::read_optional(&root.join("fence.v1"), 2048)?
            .as_deref()
            .map(Handoff::decode)
            .transpose()?;
        if let Some(record) = &fence {
            if record.anchor != current.point {
                return Err(Error::Corrupt(
                    "fence does not name the durable source head".into(),
                ));
            }
            let report = acks
                .get(&record.follower)
                .ok_or_else(|| Error::Corrupt("fence has no follower receipt".into()))?;
            if report.applied != record.anchor || report.durable != record.anchor {
                return Err(Error::Corrupt(
                    "fence follower has an inconsistent receipt".into(),
                ));
            }
        }
        Ok(Self {
            root: root.to_path_buf(),
            lineage,
            log,
            current,
            acks,
            fence,
            _lock: lock,
        })
    }

    pub fn status(&self) -> PrimaryStatus {
        PrimaryStatus {
            head: self.current.point.clone(),
            base: self.log.base().clone(),
            lineage: self.lineage.clone(),
            fenced: self.fence.is_some(),
        }
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.current
    }

    pub fn commit(&mut self, operations: Vec<Mutation>) -> Result<Batch> {
        self.commit_at(model::epoch_ms(), operations)
    }

    pub fn commit_at(&mut self, time_ms: u64, operations: Vec<Mutation>) -> Result<Batch> {
        if self.fence.is_some() {
            return Err(Error::Conflict(
                "source was permanently fenced by a handoff".into(),
            ));
        }
        let batch = Batch::new(&self.current.point, time_ms, operations)?;
        self.log.append(&batch)?;
        self.current.advance(&batch)?;
        Ok(batch)
    }

    pub fn window(&self, after: &Point, through: Lsn, limit: usize) -> Result<Vec<Batch>> {
        self.log.between(after, through, limit)
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        self.log.point(lsn)
    }

    pub fn batch(&self, lsn: Lsn) -> Result<Batch> {
        self.log.read(lsn)
    }

    pub fn journal_reads(&self) -> u64 {
        self.log.read_count()
    }

    pub fn snapshot_at(&self, lsn: Lsn) -> Result<Snapshot> {
        let base = seed::load(&self.root.join("base"))?;
        self.log.replay(base, lsn)
    }

    /// Returns the rows at a retained commit point on the source timeline.
    /// The fixed snapshot is taken while the source writer is locked, so later
    /// commits cannot change an export that is already in progress.
    pub fn seed_snapshot_at(&self, timeline: &TimelineId, lsn: Lsn) -> Result<Snapshot> {
        let head = &self.current.point;
        head.require_timeline(timeline)?;
        if lsn > head.lsn {
            return Err(Error::Scope(format!(
                "seed point {timeline}:{lsn} is ahead of source head {head}"
            )));
        }
        if lsn == head.lsn {
            return Ok(self.current.clone());
        }
        // A point below the base is not retained, and replay would report the
        // same range only after loading rows. Name the retained range here.
        self.log.point(lsn)?;
        self.snapshot_at(lsn)
    }

    pub fn record_ack(&mut self, ack: Ack) -> Result<Ack> {
        ack.validate()?;
        self.log.verify(&ack.durable)?;
        self.log.verify(&ack.applied)?;
        self.acks.persist(ack)
    }

    pub fn ack(&self, follower: &FollowerId) -> Option<&Ack> {
        self.acks.get(follower)
    }

    pub fn handoff(&self) -> Option<&Handoff> {
        self.fence.as_ref()
    }

    pub fn fence(&mut self, request: Handoff) -> Result<Handoff> {
        if let Some(existing) = &self.fence {
            if existing == &request {
                return Ok(existing.clone());
            }
            return Err(Error::Conflict(
                "source was already fenced for a different handoff".into(),
            ));
        }
        if request.anchor != self.current.point {
            return Err(Error::Conflict(
                "handoff requires the exact current source head".into(),
            ));
        }
        let ack = self
            .ack(&request.follower)
            .ok_or_else(|| Error::Conflict("handoff follower has no cumulative ACK".into()))?;
        if ack.applied != request.anchor || ack.durable != request.anchor {
            return Err(Error::Conflict(
                "handoff follower has not applied the full source head".into(),
            ));
        }
        disk::publish(&self.root.join("fence.v1"), &request.encode())?;
        self.fence = Some(request.clone());
        Ok(request)
    }
}

pub fn read_lineage(root: &Path) -> Result<Lineage> {
    Lineage::decode(&disk::read(&root.join("timeline.v1"), 2048)?)
}
