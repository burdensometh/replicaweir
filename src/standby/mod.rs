mod apply;

use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    fault::{Fault, Stage},
    model::{self, Batch, Lsn, Point, Snapshot},
    primary::{ack::Ack, journal::Journal},
    seed,
    timeline::{self, FollowerId, Handoff, Role},
    txn::{DecisionKind, Registry, SideLog, SidePoint, SideRecord},
};
use apply::Applied;
use std::path::{Path, PathBuf};

const TXN_DIR: &str = "txn";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub follower: FollowerId,
    pub base: Point,
    pub durable: Point,
    pub applied: Point,
    pub side: SidePoint,
    pub open_prepares: usize,
    pub last_applied_ms: u64,
    pub role: Role,
}

impl Progress {
    pub fn ack(&self) -> Ack {
        Ack {
            follower: self.follower.clone(),
            durable: self.durable.clone(),
            applied: self.applied.clone(),
            side: self.side,
        }
    }

    pub fn pending(&self) -> u64 {
        self.durable.lsn - self.applied.lsn
    }
}

pub struct Standby {
    root: PathBuf,
    follower: FollowerId,
    inbox: Journal,
    side: SideLog,
    registry: Registry,
    base: Snapshot,
    current: Snapshot,
    applied: Applied,
    role: Role,
    requires_reopen: bool,
    _lock: disk::WriterLock,
}

impl Standby {
    pub fn create(root: &Path, follower: FollowerId, package: &Path) -> Result<Progress> {
        let snapshot = seed::load(package)?;
        let seed_side = seed::load_side(package)?;
        Self::install(root, follower, &snapshot, seed_side)?;
        Ok(Self::open(root)?.progress())
    }

    pub fn install(
        root: &Path,
        follower: FollowerId,
        snapshot: &Snapshot,
        side_records: Vec<SideRecord>,
    ) -> Result<()> {
        disk::stage_directory(root, |stage| {
            disk::publish(
                &stage.join("node.v1"),
                &codec::seal(&format!("RW-STANDBY-v1\n{follower}\n")),
            )?;
            seed::write(&stage.join("base"), snapshot, seed::DEFAULT_CHUNK_ROWS)?;
            Journal::create(&stage.join("inbox"))?;
            SideLog::create(&stage.join(TXN_DIR))?;
            let mut side = SideLog::open(&stage.join(TXN_DIR))?;
            for record in &side_records {
                side.append(record)?;
            }
            Applied {
                point: snapshot.point.clone(),
                changed_ms: model::epoch_ms(),
            }
            .create(stage)?;
            timeline::create_role(stage)
        })
    }

    pub fn open(root: &Path) -> Result<Self> {
        let lock = disk::WriterLock::acquire(root)?;
        let follower = read_id(root)?;
        let base = seed::load(&root.join("base"))?;
        let inbox = Journal::open(&root.join("inbox"), &base.point)?;
        let side = SideLog::open(&root.join(TXN_DIR))?;
        let registry = Registry::replay(&side.all_records()?)?;
        registry.require_complete()?;
        Self::verify_side_consistency(&inbox, &registry, &base.point)?;
        let applied = Applied::read(root)?;
        inbox.verify(&applied.point)?;
        apply::check_interval(inbox.head(), &applied.point)?;
        let current = inbox.replay(base.clone(), applied.point.lsn)?;
        let role = timeline::role(root)?;
        if let Role::Primary(handoff) = &role {
            if handoff.follower != follower
                || handoff.anchor != current.point
                || handoff.anchor != *inbox.head()
            {
                return Err(Error::Corrupt(
                    "promoted node differs from its frozen standby".into(),
                ));
            }
            timeline::verify_promoted(root, handoff)?;
        }
        Ok(Self {
            root: root.to_path_buf(),
            follower,
            inbox,
            side,
            registry,
            base,
            current,
            applied,
            role,
            requires_reopen: false,
            _lock: lock,
        })
    }

    /// Cross-check replicated decision records against the durable inbox.
    /// Commit decisions whose WAL point is already retained must match it;
    /// decisions ahead of the inbox are left for a later sync to close.
    fn verify_side_consistency(
        inbox: &Journal,
        registry: &Registry,
        base: &Point,
    ) -> Result<()> {
        for entry in registry.all() {
            if let Some(decision) = &entry.decision
                && decision.kind == DecisionKind::Commit
            {
                let point = decision.committed_point()?;
                if point.timeline != base.timeline {
                    // A decision inherited across a fork lands on another
                    // timeline and has no batch in this node's inbox.
                    continue;
                }
                if point.lsn <= inbox.head().lsn && point.lsn > base.lsn {
                    inbox.verify(&point)?;
                }
            }
        }
        Ok(())
    }

    /// Promotion gate: every open prepare must hold its complete write-set
    /// locally, and every commit decision on the local timeline must have its
    /// WAL batch durably received. A replica carrying only prepare shells, or
    /// missing a committed batch, cannot pass.
    pub(crate) fn require_handoff_ready(&self, anchor: &Point) -> Result<()> {
        self.registry.require_complete()?;
        for entry in self.registry.all() {
            if let Some(decision) = &entry.decision
                && decision.kind == DecisionKind::Commit
            {
                let point = decision.committed_point()?;
                if point.timeline != anchor.timeline {
                    continue;
                }
                if point.lsn > anchor.lsn {
                    return Err(Error::Corrupt(format!(
                        "commit decision for {} is ahead of the handoff anchor",
                        entry.prepare.txid
                    )));
                }
                if point.lsn > self.base.point.lsn {
                    self.inbox.verify(&point)?;
                }
            }
        }
        Ok(())
    }

    pub fn progress(&self) -> Progress {
        Progress {
            follower: self.follower.clone(),
            base: self.base.point.clone(),
            durable: self.inbox.head().clone(),
            applied: self.applied.point.clone(),
            side: self.side.head(),
            open_prepares: self.registry.open_count(),
            last_applied_ms: self.applied.changed_ms,
            role: self.role.clone(),
        }
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.current
    }

    pub fn snapshot_at(&self, lsn: Lsn) -> Result<Snapshot> {
        if lsn > self.applied.point.lsn {
            return Err(Error::Scope(format!("point {lsn} has not been applied")));
        }
        self.inbox.replay(self.base.clone(), lsn)
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        self.inbox.point(lsn)
    }

    pub fn received(&self, lsn: Lsn) -> Result<Batch> {
        self.inbox.read(lsn)
    }

    pub fn journal_reads(&self) -> u64 {
        self.inbox.read_count()
    }

    pub fn side_head(&self) -> SidePoint {
        self.side.head()
    }

    pub fn side_window(&self, after: &SidePoint, credit: usize) -> Result<Vec<SideRecord>> {
        self.side.between(after, credit)
    }

    /// Durably accept transaction side records. Idempotent retries of already
    /// durable records are acknowledged without touching storage; any gap,
    /// chain break, timeline mismatch or malformed record is rejected.
    pub fn receive_side(&mut self, records: &[SideRecord]) -> Result<usize> {
        self.require_replica()?;
        let mut added = 0;
        for record in records {
            if record.seq() <= self.side.head().seq {
                let durable = self.side.read(record.seq())?;
                if durable != *record {
                    return Err(Error::Conflict(
                        "conflicting repeat of durable transaction record".into(),
                    ));
                }
                continue;
            }
            if record.seq() != self.side.head().seq + 1 {
                return Err(Error::Conflict(
                    "transaction records arrived with a side-log gap".into(),
                ));
            }
            if let SideRecord::Prepare(prepare) = record {
                if prepare.timeline != self.base.point.timeline {
                    return Err(Error::Scope(
                        "transaction record belongs to another timeline".into(),
                    ));
                }
            }
            if let SideRecord::Decision(decision) = record {
                if decision.timeline != self.base.point.timeline {
                    return Err(Error::Scope(
                        "transaction decision belongs to another timeline".into(),
                    ));
                }
            }
            let result = self.side.append(record);
            if matches!(result, Err(Error::Io(_))) {
                self.requires_reopen = true;
            }
            result?;
            self.registry.observe(record)?;
            added += 1;
        }
        self.registry.require_complete()?;
        Ok(added)
    }

    fn require_replica(&self) -> Result<()> {
        if self.requires_reopen {
            return Err(Error::Conflict(
                "replica needs to reopen after a storage error".into(),
            ));
        }
        if !matches!(self.role, Role::Standby) {
            return Err(Error::Conflict(
                "promoted node cannot receive or apply old source batches".into(),
            ));
        }
        if timeline::pending(&self.root)?.is_some() {
            return Err(Error::Conflict(
                "handoff pending; resume promotion before ingesting".into(),
            ));
        }
        Ok(())
    }

    pub fn receive(&mut self, batch: &Batch) -> Result<bool> {
        self.require_replica()?;
        batch.point.require_timeline(&self.base.point.timeline)?;
        if batch.point.lsn <= self.inbox.head().lsn {
            if batch.point.lsn <= self.base.point.lsn {
                return Err(Error::Scope(
                    "received batch is at or below the seed".into(),
                ));
            }
            self.inbox.verify(&batch.point)?;
            if self.inbox.read(batch.point.lsn)? != *batch {
                return Err(Error::Conflict(
                    "conflicting repeat of durable batch".into(),
                ));
            }
            return Ok(false);
        }
        let result = self.inbox.append(batch);
        if matches!(result, Err(Error::Io(_))) {
            self.requires_reopen = true;
        }
        result?;
        Ok(true)
    }

    pub fn apply(&mut self, limit: usize, fault: &mut Fault) -> Result<usize> {
        self.apply_at(limit, model::epoch_ms(), fault)
    }

    pub fn apply_at(&mut self, limit: usize, time_ms: u64, fault: &mut Fault) -> Result<usize> {
        self.require_replica()?;
        let count = usize::try_from(self.inbox.head().lsn - self.applied.point.lsn)
            .unwrap_or(usize::MAX)
            .min(limit);
        for _ in 0..count {
            let batch = self.inbox.read(self.applied.point.next_lsn()?)?;
            batch.follows(&self.current.point)?;
            let applied = Applied {
                point: batch.point.clone(),
                changed_ms: time_ms,
            };
            let result = applied.publish(&self.root);
            if matches!(result, Err(Error::Io(_))) {
                self.requires_reopen = true;
            }
            result?;
            self.current.advance(&batch)?;
            self.applied = applied;
            fault.check(Stage::AfterApply)?;
        }
        Ok(count)
    }

    pub(crate) fn promote(&mut self, handoff: &Handoff, fault: &mut Fault) -> Result<()> {
        let progress = self.progress();
        self.require_handoff_ready(&progress.durable)?;
        timeline::promote(&self.root, &progress, self.snapshot(), handoff, fault)?;
        self.role = Role::Primary(handoff.clone());
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn requires_reopen(&self) -> bool {
        self.requires_reopen
    }
}

fn read_id(root: &Path) -> Result<FollowerId> {
    let data = disk::read(&root.join("node.v1"), 1024)?;
    let mut lines = Lines::new(&data)?;
    lines.tag("RW-STANDBY-v1")?;
    let follower = FollowerId::new(lines.take()?)?;
    lines.finish()?;
    Ok(follower)
}
