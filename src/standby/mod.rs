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
    inbox: Journal,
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
        recover_rebootstrap(root)?;
        let follower = read_id(root)?;
        let base = seed::load(&root.join("base"))?;
        let inbox = Journal::open(&root.join("inbox"), &base.point)?;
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

    pub(crate) fn require_replica(&self) -> Result<()> {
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
        timeline::promote(&self.root, &progress, self.snapshot(), handoff, fault)?;
        self.role = Role::Primary(handoff.clone());
        Ok(())
    }

    /// Reset the incremental frontier at `checkpoint`. A standby whose cursor
    /// fell below the source's retained floor cannot continue from its old
    /// inbox; the caller has already delivered a fresh seed and a checkpoint
    /// snapshot at that point. The old base and inbox are replaced, and the
    /// applied frontier is pinned to the checkpoint in the same step.
    ///
    /// The operation writes a durable intent record naming the checkpoint
    /// before moving anything. `open` finishes or discards the intent, so a
    /// crash mid-swap leaves a node that can still reopen.
    pub fn rebootstrap(&mut self, checkpoint: &Snapshot) -> Result<Progress> {
        self.require_replica()?;
        checkpoint
            .point
            .require_timeline(&self.base.point.timeline)?;
        if checkpoint.point.lsn < self.inbox.base().lsn {
            return Err(Error::Conflict(
                "re-bootstrap point precedes the current base".into(),
            ));
        }
        if checkpoint.point.lsn < self.applied.point.lsn {
            return Err(Error::Conflict(
                "re-bootstrap point precedes the applied frontier".into(),
            ));
        }
        let staged = self.root.join("rebootstrap");
        let incoming = staged.join("incoming");
        if staged.exists() {
            discard_path(&staged)?;
        }
        disk::make_dir(&staged)?;
        disk::stage_directory(&incoming, |stage| {
            seed::write(&stage.join("base"), checkpoint, seed::DEFAULT_CHUNK_ROWS)?;
            Journal::create(&stage.join("inbox"))
        })?;
        // The intent names the checkpoint so recovery can validate a resumed
        // install and the applied record written at the end.
        let intent = Applied {
            point: checkpoint.point.clone(),
            changed_ms: model::epoch_ms(),
        };
        let bytes = intent.encode();
        disk::publish(&staged.join("intent.v1"), &bytes)?;
        finish_rebootstrap(&self.root, &incoming)?;
        self.base = checkpoint.clone();
        self.current = checkpoint.clone();
        self.applied = intent;
        self.inbox = Journal::open(&self.root.join("inbox"), &checkpoint.point)?;
        Ok(self.progress())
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

fn discard_path(path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    // Directories are removed recursively, so a file target is removed plainly.
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

const REBOOTSTRAP: &str = "rebootstrap";
const REBOOTSTRAP_INTENT: &str = "intent.v1";

fn finish_rebootstrap(root: &Path, incoming: &Path) -> Result<()> {
    let intent = Applied::read_intent(&root.join(REBOOTSTRAP).join(REBOOTSTRAP_INTENT))?;
    for name in ["base", "inbox"] {
        let current = root.join(name);
        let replacement = incoming.join(name);
        let retired = root.join(format!(".old-{name}"));
        if retired.exists() {
            discard_path(&retired)?;
        }
        // If the swap already happened for this name, `replacement` is gone and
        // `current` is the new tree. Otherwise move it into place.
        if replacement.exists() {
            std::fs::rename(&current, &retired)?;
            disk::sync_dir(root)?;
            std::fs::rename(&replacement, &current)?;
            disk::sync_dir(root)?;
            discard_path(&retired)?;
        }
    }
    // Publish the applied frontier before removing the intent, so a crash here
    // leaves an intent record that recovery can still finish from.
    intent.publish(root)?;
    discard_path(&root.join(REBOOTSTRAP))?;
    disk::sync_dir(root)
}

/// Complete or discard a rebootstrap that was interrupted before it finished.
fn recover_rebootstrap(root: &Path) -> Result<()> {
    let staged = root.join(REBOOTSTRAP);
    if !staged.exists() {
        discard_path(&root.join(".old-base"))?;
        return discard_path(&root.join(".old-inbox"));
    }
    // `intent.v1` is written only after the incoming trees are fully staged and
    // before any swap begins. Without it, no swap has started and the staging
    // directory can be discarded.
    if !staged.join(REBOOTSTRAP_INTENT).exists() {
        return discard_path(&staged);
    }
    let incoming = staged.join("incoming");
    // Even when both trees were already moved into place, `intent.v1` remains
    // under `staged`; finishing publishes the applied record exactly once.
    finish_rebootstrap(root, &incoming)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Mutation, TimelineId};
    use std::fs;

    fn temp_root(label: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "replicaweir-standby-unit-{}-{label}",
            std::process::id()
        ));
        if root.exists() {
            fs::remove_dir_all(&root).unwrap();
        }
        root
    }

    fn put(key: &[u8], value: &[u8]) -> Mutation {
        Mutation::Put(key.to_vec(), value.to_vec())
    }

    #[test]
    fn rebootstrap_resets_frontier_to_the_checkpoint() {
        let timeline = TimelineId::new("r").unwrap();
        let origin = Point::origin(timeline.clone());
        let first = Batch::new(&origin, 0, vec![put(b"a", b"v")]).unwrap();
        let second = Batch::new(&first.point, 0, vec![put(b"b", b"v")]).unwrap();
        let mut head = crate::model::Snapshot::empty(timeline);
        head.advance(&first).unwrap();
        head.advance(&second).unwrap();

        let seed_dir = temp_root("seed");
        seed::write(
            &seed_dir,
            &crate::model::Snapshot::empty(crate::model::TimelineId::new("r").unwrap()),
            4,
        )
        .unwrap();
        let root = temp_root("node");
        Standby::create(&root, FollowerId::new("unit-reader").unwrap(), &seed_dir).unwrap();
        let mut node = Standby::open(&root).unwrap();
        node.receive(&first).unwrap();
        node.receive(&second).unwrap();
        node.apply(2, &mut Fault::default()).unwrap();
        assert_eq!(node.progress().applied.lsn, 2);
        let progress = node.rebootstrap(&head).unwrap();
        assert_eq!(progress.applied, head.point);
        assert_eq!(progress.durable, head.point);
        assert_eq!(progress.base, head.point);
        drop(node);
        let reopened = Standby::open(&root).unwrap();
        assert_eq!(reopened.progress().applied, head.point);
        assert_eq!(reopened.snapshot().rows, head.rows);
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&seed_dir);
    }

    #[test]
    fn interrupted_rebootstrap_recovers_on_open() {
        let root = temp_root("recover");
        let seed_dir = temp_root("recover-seed");
        let timeline = TimelineId::new("x").unwrap();
        let origin = Point::origin(timeline.clone());
        let batch = Batch::new(&origin, 0, vec![put(b"a", b"1")]).unwrap();
        let mut head = crate::model::Snapshot::empty(timeline);
        head.advance(&batch).unwrap();
        seed::write(
            &seed_dir,
            &crate::model::Snapshot::empty(crate::model::TimelineId::new("x").unwrap()),
            4,
        )
        .unwrap();
        Standby::create(&root, FollowerId::new("u").unwrap(), &seed_dir).unwrap();
        drop(Standby::open(&root).unwrap());

        // Simulate a crash after the intent is durable and the old `base` was
        // retired, but before the replacement trees were moved in.
        let staged = root.join(REBOOTSTRAP);
        fs::create_dir(&staged).unwrap();
        let incoming = staged.join("incoming");
        fs::create_dir(&incoming).unwrap();
        seed::write(&incoming.join("base"), &head, 4).unwrap();
        Journal::create(&incoming.join("inbox")).unwrap();
        let intent = Applied {
            point: head.point.clone(),
            changed_ms: 7,
        };
        disk::publish(&staged.join(REBOOTSTRAP_INTENT), &intent.encode()).unwrap();

        let recovered = Standby::open(&root).unwrap();
        assert_eq!(recovered.progress().applied, head.point);
        assert_eq!(recovered.progress().base, head.point);
        assert_eq!(recovered.progress().last_applied_ms, 7);
        assert!(!staged.exists());
        assert!(!root.join(".old-base").exists());
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&seed_dir);
    }

    #[test]
    fn interrupted_rebootstrap_mid_swap_recovers_on_open() {
        let root = temp_root("mid");
        let seed_dir = temp_root("mid-seed");
        let timeline = TimelineId::new("m").unwrap();
        let origin = Point::origin(timeline.clone());
        let batch = Batch::new(&origin, 0, vec![put(b"a", b"1")]).unwrap();
        let mut head = crate::model::Snapshot::empty(timeline);
        head.advance(&batch).unwrap();
        seed::write(
            &seed_dir,
            &crate::model::Snapshot::empty(crate::model::TimelineId::new("m").unwrap()),
            4,
        )
        .unwrap();
        Standby::create(&root, FollowerId::new("m").unwrap(), &seed_dir).unwrap();
        drop(Standby::open(&root).unwrap());

        let staged = root.join(REBOOTSTRAP);
        fs::create_dir(&staged).unwrap();
        let incoming = staged.join("incoming");
        fs::create_dir(&incoming).unwrap();
        seed::write(&incoming.join("base"), &head, 4).unwrap();
        Journal::create(&incoming.join("inbox")).unwrap();
        let intent = Applied {
            point: head.point.clone(),
            changed_ms: 11,
        };
        disk::publish(&staged.join(REBOOTSTRAP_INTENT), &intent.encode()).unwrap();
        // Crash after `base` was moved into place but before `inbox` was.
        fs::rename(root.join("base"), root.join(".old-base")).unwrap();
        fs::rename(incoming.join("base"), root.join("base")).unwrap();

        let recovered = Standby::open(&root).unwrap();
        assert_eq!(recovered.progress().applied, head.point);
        assert_eq!(recovered.progress().last_applied_ms, 11);
        assert_eq!(recovered.snapshot().rows, head.rows);
        assert!(!staged.exists());
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&seed_dir);
    }
}
