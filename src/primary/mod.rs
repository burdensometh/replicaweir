pub mod ack;
pub mod commit;
pub mod journal;

use crate::{
    Error, Result, disk,
    model::{self, Batch, Lsn, Mutation, Point, Snapshot, TimelineId},
    seed,
    timeline::{FollowerId, Handoff, Lineage},
};
use ack::{Ack, AckBook};
use commit::{
    AckMode, CommitBook, CommitOutcome, CommitRequirement, CommitState, CommitStatus,
    DurableCommit, RequestId, operations_digest,
};
use journal::Journal;
use std::path::{Path, PathBuf};

pub struct Primary {
    root: PathBuf,
    lineage: Lineage,
    log: Journal,
    current: Snapshot,
    acks: AckBook,
    requests: CommitBook,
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
            CommitBook::create(&stage.join("commits"))?;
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
        let requests = CommitBook::open(&root.join("commits"), |point| log.verify(point))?;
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
            requests,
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

    pub fn record_ack(&mut self, ack: Ack) -> Result<Ack> {
        ack.validate()?;
        self.log.verify(&ack.durable)?;
        self.log.verify(&ack.applied)?;
        self.acks.persist(ack)
    }

    pub fn ack(&self, follower: &FollowerId) -> Option<&Ack> {
        self.acks.get(follower)
    }

    /// Commit a write set under an idempotent request id and a quorum
    /// requirement.
    ///
    /// The batch is always appended to the durable local WAL first. A new
    /// request then gets a persisted [`CommitRequirement`] and its current
    /// satisfaction is derived from distinct follower receipts. Retrying the
    /// same request id with the same write set returns the original batch and
    /// current state without executing the write set again; a reused id with a
    /// different write set is rejected.
    pub fn commit_durable(&mut self, request: DurableCommit) -> Result<CommitOutcome> {
        request.validate()?;
        if let Some(existing) = self.requests.get(&request.id).cloned() {
            if existing.ops_digest != operations_digest(&request.operations) {
                return Err(Error::Conflict(format!(
                    "commit request {} was already committed with a different write set",
                    request.id
                )));
            }
            let batch = self.log.read(existing.point.lsn)?;
            if batch.point != existing.point {
                return Err(Error::Corrupt(format!(
                    "commit request {} points at a changed batch identity",
                    request.id
                )));
            }
            let status = self.evaluate_commit(&existing);
            return Ok(CommitOutcome {
                batch,
                status,
                replayed: true,
            });
        }
        let committed_ms = request.committed_ms.unwrap_or_else(model::epoch_ms);
        let ops_digest = operations_digest(&request.operations);
        // commit_at enforces the permanent handoff fence for new writes.
        let batch = self.commit_at(committed_ms, request.operations)?;
        let requirement = CommitRequirement {
            request: request.id.clone(),
            point: batch.point.clone(),
            required: request.required,
            mode: request.mode,
            created_ms: committed_ms,
            ops_digest,
        };
        self.requests.persist(requirement.clone())?;
        let status = self.evaluate_commit(&requirement);
        Ok(CommitOutcome {
            batch,
            status,
            replayed: false,
        })
    }

    /// Alias for [`Primary::commit_durable`] using request-oriented wording.
    pub fn commit_request(&mut self, request: DurableCommit) -> Result<CommitOutcome> {
        self.commit_durable(request)
    }

    /// Return the queryable state of one persisted commit request.
    pub fn commit_status(&self, request: &RequestId) -> Result<CommitStatus> {
        let requirement = self
            .requests
            .get(request)
            .ok_or_else(|| Error::Scope(format!("no commit request {request}")))?;
        Ok(self.evaluate_commit(requirement))
    }

    /// Snapshot of every persisted commit request with its current state.
    pub fn commit_statuses(&self) -> Vec<CommitStatus> {
        self.requests
            .iter()
            .map(|requirement| self.evaluate_commit(requirement))
            .collect()
    }

    /// Count distinct managed followers whose cumulative receipt reaches the
    /// requirement's exact committed point in the requested frontier mode.
    fn evaluate_commit(&self, requirement: &CommitRequirement) -> CommitStatus {
        let mut followers = Vec::new();
        for (follower, ack) in self.acks.iter() {
            let frontier = match requirement.mode {
                AckMode::Durable => &ack.durable,
                AckMode::Applied => &ack.applied,
            };
            // Acknowledgements are verified against this journal when recorded
            // and again when the book reopens, so a qualifying frontier is a
            // real point of this timeline's history. The timeline and LSN gate
            // additionally refuse foreign-timeline or beyond-head receipts in
            // the counting path.
            if frontier.timeline == requirement.point.timeline
                && frontier.lsn >= requirement.point.lsn
            {
                followers.push(follower.clone());
            }
        }
        followers.sort();
        let confirmed = followers.len();
        let state = if confirmed >= requirement.required {
            CommitState::Satisfied
        } else {
            CommitState::Pending
        };
        CommitStatus {
            request: requirement.request.clone(),
            point: requirement.point.clone(),
            required: requirement.required,
            mode: requirement.mode,
            state,
            confirmed,
            followers,
        }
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
