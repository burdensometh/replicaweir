mod client;
mod config;
mod follow;
mod server;
mod types;
mod wire;

pub use client::{Client, Window};
pub use config::WindowConfig;
pub use follow::{FollowEvent, FollowOptions, FollowResult, follow, follow_with_wait, remaining};
pub use server::{serve_primary, serve_standby};
pub use types::SyncReport;

use crate::{
    Error, Result,
    fault::{Fault, Stage},
    inspect,
    standby::{Standby, SwitchOutcome},
    timeline::{Handoff, Role},
};

pub fn promote(
    source: Client,
    standby: &mut Standby,
    grant: &Handoff,
    fault: &mut Fault,
) -> Result<()> {
    if source.handoff_status()? != *grant {
        return Err(Error::Conflict(
            "handoff file differs from the source's durable fence".into(),
        ));
    }
    standby.promote(grant, fault)
}

/// Retarget a caught-up standby in place to the promoted child primary named
/// by the handoff grant. The new primary must publish exactly the grant's
/// child lineage whose base is the derived fork point, and its rows at that
/// base must equal the standby's applied rows at the parent anchor. The local
/// anchor gate and the atomic state transition live on `Standby::retarget`.
pub fn retarget(
    new_primary: Client,
    standby: &mut Standby,
    grant: &Handoff,
    fault: &mut Fault,
) -> Result<SwitchOutcome> {
    let status = new_primary.primary_status().map_err(network_failure)?;
    let lineage = grant.lineage()?;
    if status.lineage != lineage || status.base != lineage.base() {
        return Err(Error::Conflict(
            "new primary is not the child line published by the handoff grant".into(),
        ));
    }
    let (rows, row_digest) =
        inspect::row_digest_at(&new_primary, &status.base).map_err(network_failure)?;
    standby.retarget(grant, rows, row_digest, fault)
}

/// Like [`retarget`], but first proves the handoff grant is still the durable
/// fence recorded at the old source. The old source may be absent when the
/// operator only carries the grant file and the new primary address.
pub fn retarget_verified(
    new_primary: Client,
    old_source: Option<Client>,
    standby: &mut Standby,
    grant: &Handoff,
    fault: &mut Fault,
) -> Result<SwitchOutcome> {
    if let Some(old_source) = old_source {
        if old_source.handoff_status().map_err(network_failure)? != *grant {
            return Err(Error::Conflict(
                "handoff file differs from the old source's durable fence".into(),
            ));
        }
    }
    retarget(new_primary, standby, grant, fault)
}

/// Alias of [`retarget`] in the "switch follow" vocabulary.
pub fn switch_follow(
    new_primary: Client,
    standby: &mut Standby,
    grant: &Handoff,
    fault: &mut Fault,
) -> Result<SwitchOutcome> {
    retarget(new_primary, standby, grant, fault)
}

pub fn synchronize(
    source: Client,
    standby: &mut Standby,
    credit: WindowConfig,
    apply_limit: usize,
    fault: &mut Fault,
) -> Result<SyncReport> {
    let prior = standby.progress();
    if !matches!(prior.role, Role::Standby) {
        return Err(Error::Conflict(
            "promoted node cannot synchronize with its old source".into(),
        ));
    }
    let status = source.primary_status().map_err(network_failure)?;
    prior.durable.require_timeline(&status.head.timeline)?;
    if prior.durable.lsn > status.head.lsn {
        return Err(Error::Conflict(
            "durable inbox is beyond the source head".into(),
        ));
    }
    // Fix a source cutoff for this turn before requesting a bounded window.
    fault.check(Stage::BeforeSend)?;
    let window = source
        .window(&prior.durable, status.head.lsn, credit)
        .map_err(network_failure)?;
    let ending_point = window
        .batches
        .last()
        .map_or(&prior.durable, |batch| &batch.point);
    if ending_point.lsn == status.head.lsn && *ending_point != status.head {
        return Err(Error::Conflict(
            "source changed the fixed window cutoff".into(),
        ));
    }
    let mut received = 0;
    for batch in &window.batches {
        received += usize::from(standby.receive(batch)?);
        fault.check(Stage::AfterReceive)?;
    }
    let applied = standby.apply(apply_limit, fault)?;
    let progress = standby.progress();
    fault.check(Stage::BeforeAck)?;
    let _ = source
        .acknowledge(&progress.ack())
        .map_err(network_failure)?;
    fault.check(Stage::AfterAck)?;
    Ok(SyncReport {
        source: status.head,
        received,
        applied,
        progress,
    })
}

fn network_failure(error: Error) -> Error {
    match error {
        Error::Io(cause) => Error::Remote {
            code: "transport".into(),
            message: cause.to_string(),
        },
        error => error,
    }
}
