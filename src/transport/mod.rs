mod client;
mod config;
mod follow;
mod server;
mod types;
mod wire;

pub use crate::wait::WaitRead;
pub use client::{Client, WaitDeadline, Window};
pub use config::WindowConfig;
pub use follow::{FollowEvent, FollowOptions, FollowResult, follow, follow_with_wait, remaining};
pub use server::{serve_primary, serve_standby};
pub use types::SyncReport;

use crate::{
    Error, Result,
    fault::{Fault, Stage},
    inspect::{Query, ReadResult},
    model::Point,
    standby::Standby,
    timeline::{Handoff, Role},
};
use std::time::Duration;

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

/// Free-function form of [`Client::read_wait`] for callers that prefer the
/// `transport::read_wait(client, point, timeout, query)` shape.
pub fn read_wait(
    client: Client,
    minimum: &Point,
    timeout: Duration,
    query: &Query,
) -> Result<ReadResult> {
    client.read_wait(minimum, timeout, query)
}

/// Alias of [`read_wait`].
pub fn wait_read(
    client: Client,
    minimum: &Point,
    timeout: Duration,
    query: &Query,
) -> Result<ReadResult> {
    read_wait(client, minimum, timeout, query)
}
