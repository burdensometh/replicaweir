use replicaweir::{
    codec,
    inspect::ReadResult,
    model::Batch,
    primary::{PrimaryStatus, ack::Ack},
    standby::Progress,
    timeline::{Handoff, Role},
    transport::SyncReport,
    txn::{Decision, DecisionKind, Prepare},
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

pub fn prepare(prepare: &Prepare) -> String {
    format!(
        "txid={} timeline={} side_seq={} digest={} operations={}",
        prepare.txid,
        prepare.timeline,
        prepare.seq,
        prepare.digest,
        prepare.operations.len()
    )
}

pub fn decision_line(decision: &Decision) -> String {
    let outcome = match decision.kind {
        DecisionKind::Commit => format!("commit point={}", decision.committed_point().unwrap()),
        DecisionKind::Abort => "abort".to_string(),
    };
    format!(
        "txid={} timeline={} side_seq={} outcome={outcome} digest={}",
        decision.txid,
        decision.timeline,
        decision.seq,
        decision.prepare_digest
    )
}

pub fn txn_report(prepare: &Prepare, decision: Option<&Decision>) -> String {
    let state = decision.map_or("open", |decision| match decision.kind {
        DecisionKind::Commit => "committed",
        DecisionKind::Abort => "aborted",
    });
    format!(
        "txid={} state={} timeline={} digest={} side_seq={} operations={}",
        prepare.txid,
        state,
        prepare.timeline,
        prepare.digest,
        prepare.seq,
        prepare.operations.len()
    )
}

pub fn primary(status: &PrimaryStatus) -> String {
    let parent = status
        .lineage
        .parent
        .as_ref()
        .map_or("-".into(), ToString::to_string);
    format!(
        "head={} base={} parent={parent} fenced={} side={} open_prepares={}",
        status.head, status.base, status.fenced, status.side, status.open_prepares
    )
}

pub fn progress(status: &Progress) -> String {
    format!(
        "follower={} base={} durable={} applied={} pending={} side={} open_prepares={} applied_ms={} {}",
        status.follower,
        status.base,
        status.durable,
        status.applied,
        status.pending(),
        status.side,
        status.open_prepares,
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
