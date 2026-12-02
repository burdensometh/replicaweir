use replicaweir::{
    codec,
    inspect::ReadResult,
    model::Batch,
    primary::{PrimaryStatus, ack::Ack},
    standby::{Progress, SwitchOutcome},
    timeline::{Handoff, Role},
    transport::SyncReport,
};
use std::fmt::Write;

pub fn batch(batch: &Batch) -> String {
    format!(
        "point={} previous={} committed_ms={} operations={}",
        batch.point,
        batch.previous,
        batch.committed_ms,
        batch.operations.len()
    )
}

pub fn primary(status: &PrimaryStatus) -> String {
    let parent = status
        .lineage
        .parent
        .as_ref()
        .map_or("-".into(), ToString::to_string);
    format!(
        "head={} base={} parent={parent} fenced={}",
        status.head, status.base, status.fenced
    )
}

pub fn progress(status: &Progress) -> String {
    format!(
        "follower={} base={} durable={} applied={} pending={} applied_ms={} {}",
        status.follower,
        status.base,
        status.durable,
        status.applied,
        status.pending(),
        status.last_applied_ms,
        role(&status.role)
    )
}

pub fn ack(status: &Ack) -> String {
    format!(
        "follower={} durable={} applied={}",
        status.follower, status.durable, status.applied
    )
}

pub fn handoff(grant: &Handoff) -> String {
    format!(
        "follower={} anchor={} child={}",
        grant.follower, grant.anchor, grant.child
    )
}

pub fn role(role: &Role) -> String {
    match role {
        Role::Standby => "role=standby".into(),
        Role::Primary(grant) => format!("role=primary {}", handoff(grant)),
    }
}

pub fn read(result: &ReadResult) -> String {
    let mut output = format!("point={} rows={}", result.point, result.rows.len());
    for (key, value) in &result.rows {
        write!(output, "\n{}\t{}", codec::hex(key), codec::hex(value)).expect("writing to string");
    }
    output
}

pub fn sync(report: &SyncReport) -> String {
    format!(
        "source={} received={} applied_now={} {}",
        report.source,
        report.received,
        report.applied,
        progress(&report.progress)
    )
}

pub fn switch(outcome: &SwitchOutcome) -> String {
    format!(
        "retargeted follower_grant={} anchor={} child={} base={} rows={} row_digest={} resumed={}",
        outcome.grant.follower,
        outcome.grant.anchor,
        outcome.grant.child,
        outcome.base,
        outcome.rows,
        outcome.row_digest,
        outcome.resumed
    )
}
