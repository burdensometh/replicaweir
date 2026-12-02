mod apply;
mod switch;

pub use switch::SwitchOutcome;

use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    fault::{Fault, Stage},
    model::{self, Batch, Lsn, Point, Snapshot},
    primary::{ack::Ack, journal::Journal},
    seed,
    timeline::{self, FollowerId, Handoff, Role, SwitchPhase, SwitchRecord},
};
use apply::Applied;
use std::path::{Path, PathBuf};
use switch::LayoutPaths;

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
    inbox: Journal,
    base: Snapshot,
    current: Snapshot,
    applied: Applied,
    role: Role,
    paths: LayoutPaths,
    switch: Option<SwitchRecord>,
    requires_reopen: bool,
    _lock: disk::WriterLock,
}

impl Standby {
    pub fn create(root: &Path, follower: FollowerId, package: &Path) -> Result<Progress> {
        let snapshot = seed::load(package)?;
        Self::install(root, follower, &snapshot)?;
        Ok(Self::open(root)?.progress())
    }

    pub fn install(root: &Path, follower: FollowerId, snapshot: &Snapshot) -> Result<()> {
        disk::stage_directory(root, |stage| {
            disk::publish(
                &stage.join("node.v1"),
                &codec::seal(&format!("RW-STANDBY-v1\n{follower}\n")),
            )?;
            seed::write(&stage.join("base"), snapshot, seed::DEFAULT_CHUNK_ROWS)?;
            Journal::create(&stage.join("inbox"))?;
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
        let role = timeline::role(root)?;
        let switch = timeline::switch_record(root)?;
        // A committed switch record selects the child-line generation staged by
        // the retarget; an intent record leaves the complete legacy follow
        // state active until the transition is resumed and committed.
        let paths = match &switch {
            Some(record) if record.phase == SwitchPhase::Committed => LayoutPaths::follow(root),
            _ => LayoutPaths::legacy(root),
        };
        let base = seed::load(&paths.base)?;
        let inbox = Journal::open(&paths.inbox, &base.point)?;
        let applied = Applied::read_at(&paths.applied)?;
        inbox.verify(&applied.point)?;
        apply::check_interval(inbox.head(), &applied.point)?;
        let current = inbox.replay(base.clone(), applied.point.lsn)?;
        if let Some(record) = &switch {
            switch::validate_open_record(record, &base, &applied)?;
        }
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
            base,
            current,
            applied,
            role,
            paths,
            switch,
            requires_reopen: false,
            _lock: lock,
        })
    }

    pub fn switch_record(&self) -> Option<&SwitchRecord> {
        self.switch.as_ref()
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
        if self
            .switch
            .as_ref()
            .is_some_and(|record| record.phase == SwitchPhase::Intent)
        {
            return Err(Error::Conflict(
                "retarget pending; resume the switch before ingesting".into(),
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
            let result = applied.publish_at(&self.paths.applied);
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
