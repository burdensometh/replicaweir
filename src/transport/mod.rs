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
    standby::Standby,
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
    // Transaction side records are replicated independently of WAL windows so
    // a prepare (which never produces a batch) still reaches every standby.
    let mut side_received = 0;
    let mut side_cursor = prior.side;
    loop {
        let (head, records) = source
            .side_window(&side_cursor)
            .map_err(network_failure)?;
        if records.is_empty() {
            if head != side_cursor {
                return Err(Error::Conflict(
                    "source side window skipped past its frontier".into(),
                ));
            }
            break;
        }
        side_received += standby.receive_side(&records)?;
        side_cursor = records
            .last()
            .expect("non-empty side window")
            .into();
        if side_cursor.seq >= head.seq {
            break;
        }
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
        side_received,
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
