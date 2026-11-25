use crate::{
    Error, Result,
    codec::Digest,
    model::{Lsn, Point},
    primary::Primary,
    standby::Standby,
    timeline::{self, Role},
};
use std::{fmt, path::Path};

#[derive(Debug, Clone, Copy)]
pub enum ArchiveKind {
    Primary,
    Standby,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ArchiveReport {
    pub label: &'static str,
    pub base: Point,
    pub durable: Point,
    pub visible: Point,
    pub rows: usize,
    pub row_digest: Digest,
    pub from: Lsn,
    pub through: Lsn,
    pub checked: u64,
    pub mutations: u64,
    pub encoded_bytes: u64,
    pub first_commit_ms: Option<u64>,
    pub last_commit_ms: Option<u64>,
    pub state: String,
}

impl fmt::Display for ArchiveReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "archive={} base={} durable={} visible={} rows={} row_digest={} state={}",
            self.label,
            self.base,
            self.durable,
            self.visible,
            self.rows,
            self.row_digest,
            self.state
        )?;
        write!(
            f,
            "from={} through={} checked={} operations={} encoded_bytes={} first_commit_ms={} last_commit_ms={}",
            self.from,
            self.through,
            self.checked,
            self.mutations,
            self.encoded_bytes,
            self.first_commit_ms
                .map_or("-".into(), |time| time.to_string()),
            self.last_commit_ms
                .map_or("-".into(), |time| time.to_string())
        )
    }
}

struct Inventory {
    checked: u64,
    mutations: u64,
    encoded_bytes: u64,
    first_commit_ms: Option<u64>,
    last_commit_ms: Option<u64>,
}

impl Inventory {
    fn new() -> Self {
        Self {
            checked: 0,
            mutations: 0,
            encoded_bytes: 0,
            first_commit_ms: None,
            last_commit_ms: None,
        }
    }

    fn observe(&mut self, bytes: usize, operations: usize, clock: u64) -> Result<()> {
        self.checked += 1;
        self.mutations = checked_add(self.mutations, operations as u64)?;
        self.encoded_bytes = checked_add(self.encoded_bytes, bytes as u64)?;
        self.first_commit_ms.get_or_insert(clock);
        self.last_commit_ms = Some(clock);
        Ok(())
    }
}

fn checked_add(existing: u64, value: u64) -> Result<u64> {
    existing
        .checked_add(value)
        .ok_or_else(|| Error::Invalid("archive counters overflow".into()))
}

pub fn verify_archive(
    kind: ArchiveKind,
    root: &Path,
    bounds: Option<(Lsn, Lsn)>,
) -> Result<ArchiveReport> {
    match kind {
        ArchiveKind::Primary => {
            let node = Primary::open(&timeline::primary_path(root)?)?;
            let state = node.status();
            let (from, through) = range(&state.base, &state.head, bounds)?;
            let totals =
                verify_interval(node.point(from)?.clone(), through, |lsn| node.batch(lsn))?;
            let phase = if state.fenced { "fenced" } else { "writable" };
            Ok(ArchiveReport {
                label: "source",
                base: state.base,
                durable: state.head.clone(),
                visible: state.head,
                rows: node.snapshot().rows.len(),
                row_digest: node.snapshot().row_digest(),
                from,
                through,
                checked: totals.checked,
                mutations: totals.mutations,
                encoded_bytes: totals.encoded_bytes,
                first_commit_ms: totals.first_commit_ms,
                last_commit_ms: totals.last_commit_ms,
                state: phase.into(),
            })
        }
        ArchiveKind::Standby => {
            let node = Standby::open(root)?;
            let state = node.progress();
            let (from, through) = range(&state.base, &state.durable, bounds)?;
            let totals =
                verify_interval(node.point(from)?.clone(), through, |lsn| node.received(lsn))?;
            let phase = match state.role {
                Role::Standby if state.applied == state.durable => "caught-up",
                Role::Standby => "pending-apply",
                Role::Primary(_) => "promoted-archive",
            };
            Ok(ArchiveReport {
                label: "replica",
                base: state.base,
                durable: state.durable,
                visible: state.applied,
                rows: node.snapshot().rows.len(),
                row_digest: node.snapshot().row_digest(),
                from,
                through,
                checked: totals.checked,
                mutations: totals.mutations,
                encoded_bytes: totals.encoded_bytes,
                first_commit_ms: totals.first_commit_ms,
                last_commit_ms: totals.last_commit_ms,
                state: phase.into(),
            })
        }
    }
}

fn range(base: &Point, head: &Point, bounds: Option<(Lsn, Lsn)>) -> Result<(Lsn, Lsn)> {
    let (from, through) = bounds.unwrap_or((base.lsn, head.lsn));
    if from < base.lsn || through > head.lsn || through < from {
        return Err(Error::Scope(format!(
            "audit range must fit {}..={}",
            base.lsn, head.lsn
        )));
    }
    Ok((from, through))
}

fn verify_interval(
    mut prior: Point,
    through: Lsn,
    mut batch_at: impl FnMut(Lsn) -> Result<crate::model::Batch>,
) -> Result<Inventory> {
    let mut inventory = Inventory::new();
    while prior.lsn < through {
        let batch = batch_at(prior.next_lsn()?)?;
        batch.follows(&prior)?;
        inventory.observe(
            batch.encode().len(),
            batch.operations.len(),
            batch.committed_ms,
        )?;
        prior = batch.point;
    }
    Ok(inventory)
}
