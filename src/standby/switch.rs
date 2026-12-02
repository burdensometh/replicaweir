//! In-place retarget of a caught-up standby from a fenced parent line to the
//! promoted child line.
//!
//! The transition reuses the standby's already applied rows: a new local base
//! image at the child fork point is staged from those rows (no seed download),
//! a fresh child inbox is opened at the derived child base point, and a single
//! atomic metadata rename publishes the committed switch record. Before that
//! rename the directory is the complete old follow state; after it the
//! directory is the complete new child base. Re-running the command recovers
//! an interrupted transition from either side.

use super::Applied;
use crate::{
    Error, Result,
    codec::Digest,
    disk,
    fault::{Fault, Stage},
    model::{Point, Snapshot},
    primary::journal::Journal,
    seed,
    timeline::{Handoff, Role, SwitchPhase, SwitchRecord},
};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub const FOLLOW_DIR: &str = "follow";
const BASE_DIR: &str = "base";
const INBOX_DIR: &str = "inbox";
const APPLIED_FILE: &str = "applied.v1";

/// On-disk locations of the active base image, inbox journal and applied
/// frontier. The legacy layout keeps serving the original parent line; the
/// follow layout is the generation created by a committed retarget.
#[derive(Debug, Clone)]
pub(crate) struct LayoutPaths {
    pub base: PathBuf,
    pub inbox: PathBuf,
    pub applied: PathBuf,
}

impl LayoutPaths {
    pub fn legacy(root: &Path) -> Self {
        Self {
            base: root.join("base"),
            inbox: root.join("inbox"),
            applied: root.join("applied.v1"),
        }
    }

    pub fn follow(root: &Path) -> Self {
        let generation = root.join(FOLLOW_DIR);
        Self {
            base: generation.join(BASE_DIR),
            inbox: generation.join(INBOX_DIR),
            applied: generation.join(APPLIED_FILE),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwitchOutcome {
    pub grant: Handoff,
    pub base: Point,
    pub rows: usize,
    pub row_digest: Digest,
    pub resumed: bool,
}

impl crate::standby::Standby {
    /// Verify the local parent-anchor gate and atomically retarget this
    /// standby to the child line named by `grant`. `remote_rows` and
    /// `remote_digest` are the new primary's rows at the child base point and
    /// must equal the locally applied rows at the parent anchor.
    pub fn retarget(
        &mut self,
        grant: &Handoff,
        remote_rows: usize,
        remote_digest: Digest,
        fault: &mut Fault,
    ) -> Result<SwitchOutcome> {
        retarget_inner(self, grant, remote_rows, remote_digest, fault)
    }

    /// Alias of [`Standby::retarget`] using the "switch follow" vocabulary.
    pub fn switch_follow(
        &mut self,
        grant: &Handoff,
        remote_rows: usize,
        remote_digest: Digest,
        fault: &mut Fault,
    ) -> Result<SwitchOutcome> {
        self.retarget(grant, remote_rows, remote_digest, fault)
    }
}

fn retarget_inner(
    node: &mut crate::standby::Standby,
    grant: &Handoff,
    remote_rows: usize,
    remote_digest: Digest,
    fault: &mut Fault,
) -> Result<SwitchOutcome> {
    let root = node.root().to_path_buf();
    let existing = crate::timeline::switch_record(&root)?;

    if let Some(record) = &existing {
        if record.phase == SwitchPhase::Committed {
            if &record.grant != grant {
                return Err(Error::Conflict(
                    "node already follows a different child timeline".into(),
                ));
            }
            if node.switch.as_ref().map_or(true, |current| {
                current.phase != SwitchPhase::Committed || current.grant != grant.clone()
            }) {
                activate_follow(node, record.clone())?;
            }
            return Ok(SwitchOutcome {
                grant: grant.clone(),
                base: grant.lineage()?.base(),
                rows: record.rows as usize,
                row_digest: record.row_digest,
                resumed: true,
            });
        }
        if &record.grant != grant {
            return Err(Error::Conflict(
                "another retarget is pending for a different handoff".into(),
            ));
        }
    }

    // The reuse gate: the node must still be a plain standby whose continuous
    // durable receipt and applied frontier both stop exactly at the verifiable
    // parent anchor, with rows identical to the child base.
    if !matches!(node.role, Role::Standby) {
        return Err(Error::Conflict(
            "only a standby in standby role can retarget".into(),
        ));
    }
    let progress = node.progress();
    require_parent_anchor(&progress.durable, &progress.applied, grant)?;
    if node.snapshot().point != grant.anchor {
        return Err(Error::Conflict(
            "local applied snapshot is not the parent anchor".into(),
        ));
    }
    let lineage = grant.lineage()?;
    let base_point = lineage.base();
    let local_rows = node.snapshot().rows.len();
    let local_digest = node.snapshot().row_digest();
    if remote_rows != local_rows || remote_digest != local_digest {
        return Err(Error::Conflict(format!(
            "retarget refused: local rows at the parent anchor do not match the child base \
             at {base_point} (local rows={local_rows} digest={local_digest}, \
             child rows={remote_rows} digest={remote_digest})"
        )));
    }

    if existing.is_none() {
        let intent = SwitchRecord::new(
            grant.clone(),
            SwitchPhase::Intent,
            local_rows as u64,
            local_digest,
        );
        crate::timeline::publish_switch_intent(&root, &intent)?;
    }
    fault.check(Stage::AfterSwitchIntent)?;

    // Stage the complete new generation before publishing the commit marker.
    // A leftover generation from an interrupted attempt is unreferenced while
    // the switch record is still an intent, so it is safe to replace.
    let generation = root.join(FOLLOW_DIR);
    if generation.exists() {
        fs::remove_dir_all(&generation)?;
    }
    disk::make_dir(&generation)?;
    let view = Snapshot {
        point: base_point.clone(),
        rows: node.snapshot().rows.clone(),
    };
    seed::write(&generation.join(BASE_DIR), &view, seed::DEFAULT_CHUNK_ROWS)?;
    Journal::create(&generation.join(INBOX_DIR))?;
    Applied {
        point: base_point.clone(),
        changed_ms: crate::model::epoch_ms(),
    }
    .create_at(&generation.join(APPLIED_FILE))?;
    fault.check(Stage::AfterSwitchBase)?;

    // The atomic metadata rename is the linearization point between the two
    // complete states.
    let committed = SwitchRecord::new(
        grant.clone(),
        SwitchPhase::Committed,
        local_rows as u64,
        local_digest,
    );
    crate::timeline::commit_switch(&root, &committed)?;
    fault.check(Stage::AfterSwitchCommit)?;

    activate_follow(node, committed)?;
    Ok(SwitchOutcome {
        grant: grant.clone(),
        base: base_point,
        rows: local_rows,
        row_digest: local_digest,
        resumed: false,
    })
}

/// Reject every local frontier that is not exactly the parent anchor, with a
/// distinct reason for crossing the fork point or colliding LSNs on another
/// chain.
fn require_parent_anchor(durable: &Point, applied: &Point, grant: &Handoff) -> Result<()> {
    if *durable == grant.anchor && *applied == grant.anchor {
        return Ok(());
    }
    if durable.timeline != grant.anchor.timeline || applied.timeline != grant.anchor.timeline {
        return Err(Error::Conflict(format!(
            "retarget refused: local follow is on timeline {} / {} but the handoff parent anchor is {}",
            durable.timeline, applied.timeline, grant.anchor
        )));
    }
    if durable.lsn > grant.anchor.lsn || applied.lsn > grant.anchor.lsn {
        return Err(Error::Conflict(format!(
            "retarget refused: local continuous receipt or apply crossed the fork anchor {} \
             (durable={durable}, applied={applied}); a frontier past the fork cannot reuse the parent data",
            grant.anchor
        )));
    }
    let same_lsn_other_chain =
        |point: &Point| point.lsn == grant.anchor.lsn && point.chain != grant.anchor.chain;
    if same_lsn_other_chain(durable) || same_lsn_other_chain(applied) {
        return Err(Error::Conflict(format!(
            "retarget refused: LSN {} exists on a different chain than the verifiable parent anchor {} \
             (durable={durable}, applied={applied})",
            grant.anchor.lsn, grant.anchor
        )));
    }
    Err(Error::Conflict(format!(
        "retarget refused: both the durable receipt and the applied point must stop exactly at the \
         parent anchor {} (durable={durable}, applied={applied}); sync and apply the standby to that \
         exact point first",
        grant.anchor
    )))
}

/// Reload the standby's active storage from the committed follow generation
/// and replace the in-memory layout so the same node instance immediately
/// serves and syncs the child line.
fn activate_follow(node: &mut crate::standby::Standby, record: SwitchRecord) -> Result<()> {
    let paths = LayoutPaths::follow(&node.root);
    let base = seed::load(&paths.base)?;
    let inbox = Journal::open(&paths.inbox, &base.point)?;
    let applied = Applied::read_at(&paths.applied)?;
    inbox.verify(&applied.point)?;
    super::apply::check_interval(inbox.head(), &applied.point)?;
    let current = inbox.replay(base.clone(), applied.point.lsn)?;
    validate_committed(&record, &base, &applied)?;
    node.paths = paths;
    node.base = base;
    node.inbox = inbox;
    node.applied = applied;
    node.current = current;
    node.switch = Some(record);
    Ok(())
}

fn validate_committed(record: &SwitchRecord, base: &Snapshot, applied: &Applied) -> Result<()> {
    let expected_base = record.base_point()?;
    if base.point != expected_base {
        return Err(Error::Corrupt(
            "committed switch base image disagrees with the switch record".into(),
        ));
    }
    if record.rows != base.rows.len() as u64 || record.row_digest != base.row_digest() {
        return Err(Error::Corrupt(
            "committed switch row evidence disagrees with its base image".into(),
        ));
    }
    if applied.point.timeline != record.grant.child {
        return Err(Error::Corrupt(
            "switched applied frontier is not on the child timeline".into(),
        ));
    }
    Ok(())
}

/// Open-time validation for a directory that already carries a committed
/// switch record. The layout selection itself lives in `Standby::open`.
pub(crate) fn validate_open_record(
    record: &SwitchRecord,
    base: &Snapshot,
    applied: &Applied,
) -> Result<()> {
    if record.phase != SwitchPhase::Committed {
        return Ok(());
    }
    validate_committed(record, base, applied)
}
