mod records;

pub use records::{FollowerId, Handoff, Lineage, Role};

use crate::{
    Error, Result, disk,
    fault::{Fault, Stage},
    model::Snapshot,
    primary::{self, Primary},
    standby::Progress,
    txn::{SideLog, SideRecord},
};
use std::path::{Path, PathBuf};

const ROLE: &str = "role.v1";
const INTENT: &str = "promotion.v1";
const PROMOTED: &str = "primary";
const TXN_DIR: &str = "txn";

pub(crate) fn create_role(root: &Path) -> Result<()> {
    disk::publish(&root.join(ROLE), &Role::Standby.encode())
}

pub fn role(root: &Path) -> Result<Role> {
    Role::decode(&disk::read(&root.join(ROLE), 4096)?)
}

pub(crate) fn pending(root: &Path) -> Result<Option<Handoff>> {
    disk::read_optional(&root.join(INTENT), 2048)?
        .as_deref()
        .map(Handoff::decode)
        .transpose()
}

pub(crate) fn promote(
    root: &Path,
    progress: &Progress,
    snapshot: &Snapshot,
    grant: &Handoff,
    fault: &mut Fault,
) -> Result<()> {
    if grant.follower != progress.follower
        || grant.anchor != progress.applied
        || grant.anchor != progress.durable
        || grant.anchor != snapshot.point
    {
        return Err(Error::Conflict(
            "handoff does not match the complete local applied point".into(),
        ));
    }
    if let Role::Primary(existing) = role(root)? {
        if &existing == grant {
            verify_promoted(root, grant)?;
            return disk::remove_file(&root.join(INTENT));
        }
        return Err(Error::Conflict(
            "node was promoted by a different handoff".into(),
        ));
    }
    match pending(root)? {
        Some(existing) if &existing != grant => {
            return Err(Error::Conflict("another promotion is pending".into()));
        }
        Some(_) => {}
        None => disk::publish(&root.join(INTENT), &grant.encode())?,
    }
    fault.check(Stage::AfterIntent)?;

    let lineage = grant.lineage()?;
    let destination = root.join(PROMOTED);
    if destination.exists() {
        let promoted = Primary::open_prepared(&destination)?;
        if promoted.status().lineage != lineage
            || promoted.snapshot().point != lineage.base()
            || promoted.snapshot().rows != snapshot.rows
        {
            return Err(Error::Corrupt(
                "staged primary disagrees with promotion intent".into(),
            ));
        }
    } else {
        let view = Snapshot {
            point: lineage.base(),
            rows: snapshot.rows.clone(),
        };
        Primary::initialize(&destination, &lineage, &view)?;
        // Hand the child every durable transaction record, including write-sets
        // still open at the fork point, so the new writer can resume deciding
        // prepared transactions. The side chain and sequence space continue
        // unchanged across the fork.
        let records = side_records(root)?;
        let mut side = SideLog::open(&destination.join(TXN_DIR))?;
        for record in records {
            side.append(&record)?;
        }
        // Re-open the child through its full recovery path: decisions whose
        // commit batch lands on the child timeline are reconciled here.
        Primary::open_prepared(&destination)?;
    }
    fault.check(Stage::AfterPrimary)?;
    disk::replace(&root.join(ROLE), &Role::Primary(grant.clone()).encode())?;
    fault.check(Stage::AfterRole)?;
    disk::remove_file(&root.join(INTENT))
}

pub fn primary_path(root: &Path) -> Result<PathBuf> {
    match disk::read_optional(&root.join(ROLE), 4096)? {
        None => {
            primary::read_lineage(root)?;
            Ok(root.to_path_buf())
        }
        Some(bytes) => match Role::decode(&bytes)? {
            Role::Standby => Err(Error::Conflict(
                "standby has no published primary role".into(),
            )),
            Role::Primary(grant) => {
                verify_promoted(root, &grant)?;
                Ok(root.join(PROMOTED))
            }
        },
    }
}

pub(crate) fn verify_promoted(root: &Path, grant: &Handoff) -> Result<()> {
    if primary::read_lineage(&root.join(PROMOTED))? != grant.lineage()? {
        return Err(Error::Corrupt(
            "published primary lineage disagrees with role".into(),
        ));
    }
    Ok(())
}

fn side_records(root: &Path) -> Result<Vec<SideRecord>> {
    let side = SideLog::open(&root.join(TXN_DIR))?;
    side.all_records()
}
