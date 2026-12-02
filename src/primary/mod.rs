pub mod ack;
pub mod journal;
pub mod retention;

use crate::{
    Error, Result, disk,
    model::{self, Batch, Lsn, Mutation, Point, Snapshot, TimelineId},
    seed,
    timeline::{FollowerId, Handoff, Lineage},
};
use ack::{Ack, AckBook};
use journal::Journal;
use retention::Retention;
use std::path::{Path, PathBuf};

pub struct Primary {
    root: PathBuf,
    lineage: Lineage,
    log: Journal,
    current: Snapshot,
    acks: AckBook,
    retention: Retention,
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
            disk::publish(
                &stage.join("retention.v1"),
                &Retention::new(snapshot.point.clone(), []).encode(),
            )?;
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
        let retention = read_retention(root, &lineage)?;
        let base = read_checkpoint(root, &retention.floor)?;
        let log = Journal::open(&root.join("wal"), &retention.floor)?;
        let current = log.replay(base, log.head().lsn)?;
        // Remove any checkpoint written just before a crash that occurred
        // before `retention.v1` advanced; only the current floor's checkpoint
        // is authoritative.
        prune_checkpoints(root, retention.floor.lsn);
        let acks = AckBook::open(&root.join("acks"), &retention.floor, |point| {
            log.verify(point)
        })?;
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
            retention,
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
        let base = read_checkpoint(&self.root, &self.retention.floor)?;
        self.log.replay(base, lsn)
    }

    pub fn record_ack(&mut self, ack: Ack) -> Result<Ack> {
        ack.validate()?;
        ack.durable.require_timeline(&self.log.base().timeline)?;
        if ack.durable.lsn < self.log.base().lsn {
            return Err(Error::Rebootstrap(format!(
                "receipt at {} precedes the retained floor {}; re-bootstrap first",
                ack.durable,
                self.log.base()
            )));
        }
        self.log.verify(&ack.durable)?;
        self.log.verify(&ack.applied)?;
        self.acks.persist(ack)
    }

    pub fn ack(&self, follower: &FollowerId) -> Option<&Ack> {
        self.acks.get(follower)
    }

    /// The point reclaimed up to, given managed receipts.
    ///
    /// The floor is the minimum durable point reported by the managed set. A
    /// managed follower with no receipt counts as the current retained floor,
    /// so it can hold reclamation back but never pushes it below what has
    /// already been reclaimed. With no managed followers there is nothing to
    /// constrain the floor, so reclamation is a no-op rather than deleting the
    /// entire log.
    pub fn managed_floor(&self) -> Result<Point> {
        if self.retention.followers.is_empty() {
            return Ok(self.log.base().clone());
        }
        let mut floor = self.log.head().clone();
        for follower in &self.retention.followers {
            let point = match self.acks.get(follower) {
                Some(ack) => ack.durable.clone(),
                None => self.log.base().clone(),
            };
            if point.lsn < floor.lsn {
                floor = point;
            } else if point.lsn == floor.lsn && point != floor {
                return Err(Error::Conflict(format!(
                    "managed followers disagree on {point}"
                )));
            }
        }
        if floor.lsn < self.log.base().lsn {
            floor = self.log.base().clone();
        }
        Ok(floor)
    }

    pub fn retention(&self) -> &Retention {
        &self.retention
    }

    /// Register a managed follower. It joins at the current floor, so a receipt
    /// it has not yet sent cannot move the floor backwards on its behalf.
    pub fn admit(&mut self, follower: FollowerId) -> Result<Retention> {
        if self.retention.contains(&follower) {
            return Ok(self.retention.clone());
        }
        let mut followers = self.retention.followers.clone();
        followers.insert(follower);
        self.write_retention(Retention::new(self.retention.floor.clone(), followers))
    }

    /// Advance and apply the retention floor from managed receipts. The floor
    /// only moves forward and never below the current one.
    pub fn reclaim(&mut self) -> Result<Retention> {
        let floor = self.managed_floor()?;
        if floor.lsn <= self.log.base().lsn {
            // Still clear any records an interrupted reclamation left behind.
            self.log.clear_leftovers()?;
            return Ok(self.retention.clone());
        }
        self.write_retention(Retention::new(floor, self.retention.followers.clone()))
    }

    fn write_retention(&mut self, next: Retention) -> Result<Retention> {
        if next.floor.lsn < self.retention.floor.lsn
            || (next.floor.lsn == self.retention.floor.lsn && next.floor != self.retention.floor)
        {
            return Err(Error::Conflict(
                "retention floor cannot move backwards".into(),
            ));
        }
        // Publish the checkpoint for the new floor first, then the durable
        // floor record, then delete the old records and checkpoint. A crash at
        // any point leaves `retention.v1` naming a floor whose checkpoint is
        // already durable. The initial checkpoint lives in `base`; later ones
        // are versioned by floor LSN under `checkpoints/`.
        if next.floor != self.retention.floor {
            let checkpoint = self.log.replay(
                read_checkpoint(&self.root, &self.retention.floor)?,
                next.floor.lsn,
            )?;
            let directory = checkpoint_dir(&self.root, next.floor.lsn);
            if !directory.parent().is_some_and(|parent| parent.exists()) {
                disk::make_dir(&self.root.join("checkpoints"))?;
            }
            if directory.exists() {
                std::fs::remove_dir_all(&directory)?;
            }
            seed::write(&directory, &checkpoint, seed::DEFAULT_CHUNK_ROWS)?;
        }
        disk::replace(&self.root.join("retention.v1"), &next.encode())?;
        self.log.advance_retained(&next.floor)?;
        let previous = std::mem::replace(&mut self.retention, next.clone());
        if previous.floor != next.floor && previous.floor != self.lineage.base() {
            let stale = checkpoint_dir(&self.root, previous.floor.lsn);
            let _ = std::fs::remove_dir_all(stale);
        }
        Ok(next)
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

/// The checkpoint directory for a given floor. The origin or fork point uses
/// the initial `base` package; a reclaimed floor uses a versioned package.
fn checkpoint_dir(root: &Path, lsn: Lsn) -> PathBuf {
    root.join("checkpoints").join(format!("{lsn:020}"))
}

fn read_checkpoint(root: &Path, floor: &Point) -> Result<Snapshot> {
    let lineage = read_lineage(root)?;
    let directory = if floor.lsn == lineage.base().lsn {
        root.join("base")
    } else {
        checkpoint_dir(root, floor.lsn)
    };
    let snapshot = seed::load(&directory)?;
    if snapshot.point != *floor {
        return Err(Error::Corrupt(format!(
            "checkpoint at {} does not match the retention floor {floor}",
            directory.display()
        )));
    }
    Ok(snapshot)
}

/// Delete checkpoints other than the one for the live floor.
fn prune_checkpoints(root: &Path, floor_lsn: Lsn) {
    let checkpoints = root.join("checkpoints");
    let Ok(entries) = std::fs::read_dir(&checkpoints) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy() != format!("{floor_lsn:020}") {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

pub fn read_retention(root: &Path, lineage: &Lineage) -> Result<Retention> {
    match disk::read_optional(&root.join("retention.v1"), 8192)? {
        Some(bytes) => {
            let record = Retention::decode(&bytes)?;
            record.floor.require_timeline(&lineage.timeline)?;
            Ok(record)
        }
        // A source written before retention was introduced keeps everything
        // from its origin or fork point.
        None => Ok(Retention::new(lineage.base(), [])),
    }
}
