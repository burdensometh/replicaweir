mod client;
mod config;
mod follow;
mod server;
mod types;
mod wire;

use crate::{
    Error, Result,
    fault::{Fault, Stage},
    seed,
    standby::{Progress, Standby},
    timeline::{Handoff, Role},
};
pub use client::{Client, Window};
pub use config::WindowConfig;
pub use follow::{FollowEvent, FollowOptions, FollowResult, follow, follow_with_wait, remaining};
pub use server::{serve_primary, serve_standby};
use std::path::Path;
pub use types::SyncReport;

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
    // The source is authoritative about its floor. A cursor strictly below
    // the retained floor is refused here as `Rebootstrap`; a cursor exactly at
    // the floor continues normally.
    fault.check(Stage::BeforeSend)?;
    let window = source
        .window(&prior.durable, status.head.lsn, credit)
        .map_err(network_failure)?;
    finish_sync(source, standby, status.head, window, apply_limit, fault)
}

/// Replace a standby's frontier with a fresh seed at the source's retained
/// floor. The caller is expected to revisit sync after this returns.
pub fn bootstrap_source(
    source: Client,
    standby: &mut Standby,
    directory: &Path,
    fault: &mut Fault,
) -> Result<Progress> {
    if directory.exists() {
        return Err(Error::Conflict(format!(
            "re-bootstrap directory {} already exists",
            directory.display()
        )));
    }
    standby.require_replica()?;
    let before = standby.progress();
    let manifest = source
        .export_bootstrap_seed(directory, seed::DEFAULT_CHUNK_ROWS)
        .map_err(network_failure)?;
    let snapshot = seed::load(directory)?;
    std::fs::remove_dir_all(directory)?;
    if manifest.point != snapshot.point {
        return Err(Error::Corrupt(
            "bootstrap seed disagrees with its manifest".into(),
        ));
    }
    if snapshot.point.lsn < before.applied.lsn {
        return Err(Error::Conflict(
            "bootstrap seed precedes the replica's applied point".into(),
        ));
    }
    // Register the follower before installing the seed so the source accounts
    // for it at the floor even if this process dies mid-install.
    source.admit(&before.follower).map_err(network_failure)?;
    fault.check(Stage::AfterReceive)?;
    standby.rebootstrap(&snapshot)
}

/// One-shot bootstrap for the offline `rebootstrap-disk` command.
pub fn bootstrap_once(
    source: Client,
    standby: &mut Standby,
    directory: &Path,
    fault: &mut Fault,
) -> Result<Progress> {
    bootstrap_source(source, standby, directory, fault)
}
fn finish_sync(
    source: Client,
    standby: &mut Standby,
    head: crate::model::Point,
    window: crate::transport::Window,
    apply_limit: usize,
    fault: &mut Fault,
) -> Result<SyncReport> {
    let prior = standby.progress();
    let ending_point = window
        .batches
        .last()
        .map_or(&prior.durable, |batch| &batch.point);
    if ending_point.lsn == head.lsn && *ending_point != head {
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
        source: head,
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
