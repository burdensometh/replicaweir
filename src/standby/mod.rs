mod apply;
mod coverage;

pub use coverage::Coverage;

use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    fault::{Fault, Stage},
    inspect::Query,
    model::{self, Batch, Lsn, Point, Snapshot},
    primary::{ack::Ack, journal::Journal},
    seed,
    timeline::{self, FollowerId, Handoff, Role},
};
use apply::Applied;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub follower: FollowerId,
    pub base: Point,
    pub durable: Point,
    pub applied: Point,
    pub last_applied_ms: u64,
    pub role: Role,
}

impl Progress {
    pub fn ack(&self) -> Ack {
        Ack {
            follower: self.follower.clone(),
            durable: self.durable.clone(),
            applied: self.applied.clone(),
        }
    }

    pub fn pending(&self) -> u64 {
        self.durable.lsn - self.applied.lsn
    }
}

pub struct Standby {
    root: PathBuf,
    follower: FollowerId,
    coverage: Coverage,
    inbox: Journal,
    base: Snapshot,
    current: Snapshot,
    applied: Applied,
    role: Role,
    requires_reopen: bool,
    _lock: disk::WriterLock,
}

impl Standby {
    pub fn create(
        root: &Path,
        follower: FollowerId,
        package: &Path,
        coverage: &Coverage,
    ) -> Result<Progress> {
        let snapshot = seed::load(package)?;
        Self::install(root, follower, &snapshot, coverage)?;
        Ok(Self::open(root)?.progress())
    }

    pub fn install(
        root: &Path,
        follower: FollowerId,
        snapshot: &Snapshot,
        coverage: &Coverage,
    ) -> Result<()> {
        disk::stage_directory(root, |stage| {
            disk::publish(
                &stage.join("node.v1"),
                &codec::seal(&format!("RW-STANDBY-v1\n{follower}\n")),
            )?;
            // Only the chosen interval is materialized. The seed point stays
            // the full history point; omitted rows are coverage, not lag.
            let scoped = coverage.view(snapshot);
            seed::write(&stage.join("base"), &scoped, seed::DEFAULT_CHUNK_ROWS)?;
            Journal::create(&stage.join("inbox"))?;
            Applied {
                point: snapshot.point.clone(),
                changed_ms: model::epoch_ms(),
            }
            .create(stage)?;
            coverage.create(stage)?;
            timeline::create_role(stage)
        })
    }

    pub fn open(root: &Path) -> Result<Self> {
        let lock = disk::WriterLock::acquire(root)?;
        let follower = read_id(root)?;
        let coverage = Coverage::read(root)?;
        let base = seed::load(&root.join("base"))?;
        let inbox = Journal::open(&root.join("inbox"), &base.point)?;
        let applied = Applied::read(root)?;
        inbox.verify(&applied.point)?;
        apply::check_interval(inbox.head(), &applied.point)?;
        let current = inbox.replay_scoped(base.clone(), applied.point.lsn, Some(&coverage))?;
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
            coverage,
            inbox,
            base,
            current,
            applied,
            role,
            requires_reopen: false,
            _lock: lock,
        })
    }

    pub fn progress(&self) -> Progress {
        Progress {
            follower: self.follower.clone(),
            base: self.base.point.clone(),
            durable: self.inbox.head().clone(),
            applied: self.applied.point.clone(),
            last_applied_ms: self.applied.changed_ms,
            role: self.role.clone(),
        }
    }

    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.current
    }

    pub fn snapshot_at(&self, lsn: Lsn) -> Result<Snapshot> {
        if lsn > self.applied.point.lsn {
            return Err(Error::Scope(format!("point {lsn} has not been applied")));
        }
        // The stored base already excludes uncovered rows and replay only
        // applies covered mutations, so the rebuilt view stays in scope.
        self.inbox
            .replay_scoped(self.base.clone(), lsn, Some(&self.coverage))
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

    /// Refuse reads whose key interval cannot touch the fixed coverage. A
    /// point lookup outside coverage is an explicit scope failure rather than
    /// an empty result; overlapping ranges return their in-scope intersection.
    pub fn check_read(&self, query: &Query) -> Result<()> {
        self.coverage.check_query(query)
    }

    /// Validate a paging request against the fixed coverage. Reconciliation
    /// names the interval explicitly; it must fit inside the coverage. The
    /// exclusive cursor is not rejected here: once it reaches the coverage
    /// upper key, the bounded scan simply returns an empty final page.
    pub fn check_page(&self, request: &crate::inspect::PageRequest) -> Result<()> {
        if let Some(coverage_lower) = &self.coverage.lower
            && request
                .lower()
                .is_some_and(|low| low.as_slice() < coverage_lower.as_slice())
        {
            return Err(Error::Scope(format!(
                "page lower key {} is outside standby coverage {}",
                codec::hex(request.lower().expect("presence checked")),
                self.coverage
            )));
        }
        if let Some(coverage_upper) = &self.coverage.upper
            && request
                .upper()
                .is_some_and(|high| high.as_slice() > coverage_upper.as_slice())
        {
            return Err(Error::Scope(format!(
                "page upper key {} is outside standby coverage {}",
                codec::hex(request.upper().expect("presence checked")),
                self.coverage
            )));
        }
        if let Some(upper) = &self.coverage.upper
            && request
                .after()
                .is_some_and(|after| after.as_slice() > upper.as_slice())
        {
            return Err(Error::Scope(format!(
                "page cursor {} is past standby coverage {}",
                codec::hex(request.after().expect("presence checked")),
                self.coverage
            )));
        }
        Ok(())
    }

    /// Materialized interval bounds for paging.
    pub fn page_lower(&self) -> Option<&[u8]> {
        self.coverage.lower.as_deref()
    }

    pub fn page_upper(&self) -> Option<&[u8]> {
        self.coverage.upper.as_deref()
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
            // Advance the point and only materialize mutations on covered
            // keys. A batch that misses the interval entirely still moves the
            // applied frontier and therefore the cumulative receipt.
            self.advance_covered(&batch)?;
            self.applied = applied;
            fault.check(Stage::AfterApply)?;
        }
        Ok(count)
    }

    fn advance_covered(&mut self, batch: &Batch) -> Result<()> {
        batch.follows(&self.current.point)?;
        for operation in &batch.operations {
            if self.coverage.contains(operation.key()) {
                operation.apply(&mut self.current.rows);
            }
        }
        self.current.point = batch.point.clone();
        Ok(())
    }

    pub(crate) fn promote(&mut self, handoff: &Handoff, fault: &mut Fault) -> Result<()> {
        let progress = self.progress();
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
