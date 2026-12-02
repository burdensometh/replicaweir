use crate::{
    Error, Result, codec, disk,
    inspect::{ArchiveKind, Query, ReadResult},
    model::{Lsn, Snapshot, TimelineId},
    primary::Primary,
    standby::Standby,
    timeline,
};
use std::{collections::BTreeSet, fmt, path::Path};

const HEADER: &str = "RW-HISTORY-QUERIES-v1";
const MAX_INPUT_BYTES: usize = 2 * 1024 * 1024;
const MAX_QUERIES: usize = 1024;

#[derive(Debug, PartialEq, Eq)]
pub struct HistoryQuery {
    pub label: String,
    pub timeline: TimelineId,
    pub lsn: Lsn,
    pub key: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct HistoryAudit {
    pub rows: Vec<HistoryAnswer>,
    pub journal_reads: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct HistoryAnswer {
    pub label: String,
    pub key: Vec<u8>,
    pub result: Observation,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Observation {
    Read(ReadResult),
    Unavailable(String),
}

impl fmt::Display for HistoryAudit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "queries={} journal_reads={}",
            self.rows.len(),
            self.journal_reads
        )?;
        for row in &self.rows {
            write!(f, "\nquery={} key={}", row.label, codec::hex(&row.key))?;
            match &row.result {
                Observation::Read(result) => {
                    write!(f, " point={}", result.point)?;
                    match result.get(&row.key) {
                        Some(value) => write!(f, " value={}", codec::hex(value))?,
                        None => f.write_str(" absent")?,
                    }
                }
                Observation::Unavailable(reason) => write!(f, " unavailable={reason}")?,
            }
        }
        Ok(())
    }
}

pub fn load_history_queries(path: &Path) -> Result<Vec<HistoryQuery>> {
    let bytes = disk::read(path, MAX_INPUT_BYTES)?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Invalid("history queries are not UTF-8".into()))?;
    let mut lines = text.lines();
    if lines.next() != Some(HEADER) {
        return Err(Error::Invalid(
            "history query file has the wrong header".into(),
        ));
    }
    let mut labels = BTreeSet::new();
    let mut queries = Vec::new();
    for line in lines {
        if queries.len() == MAX_QUERIES {
            return Err(Error::Invalid("history query count exceeds limit".into()));
        }
        let [label, timeline, lsn, key] = codec::fields(line)?;
        let label = TimelineId::new(label)?.to_string();
        if !labels.insert(label.clone()) {
            return Err(Error::Invalid(format!(
                "duplicate history query label {label}"
            )));
        }
        let key = codec::unhex(key)?;
        crate::model::validate_key(&key)?;
        queries.push(HistoryQuery {
            label,
            timeline: TimelineId::new(timeline)?,
            lsn: codec::number(lsn, "history LSN")?,
            key,
        });
    }
    if queries.is_empty() {
        return Err(Error::Invalid("history query file has no queries".into()));
    }
    Ok(queries)
}

pub fn audit_history(
    kind: ArchiveKind,
    root: &Path,
    queries: &[HistoryQuery],
) -> Result<HistoryAudit> {
    match kind {
        ArchiveKind::Primary => {
            let node = Primary::open(&timeline::primary_path(root)?)?;
            audit(
                queries,
                node.snapshot(),
                |timeline, lsn| node.history_at(timeline, lsn),
                || node.journal_reads(),
            )
        }
        ArchiveKind::Standby => {
            let node = Standby::open(root)?;
            let own = node.snapshot().point.timeline.clone();
            audit(
                queries,
                node.snapshot(),
                |timeline, lsn| {
                    if timeline != &own {
                        return Err(Error::Scope(format!(
                            "standby retained only timeline {own}; {timeline} is not readable"
                        )));
                    }
                    node.snapshot_at(lsn)
                },
                || node.journal_reads(),
            )
        }
    }
}

fn audit(
    queries: &[HistoryQuery],
    current: &Snapshot,
    mut historical: impl FnMut(&TimelineId, Lsn) -> Result<Snapshot>,
    reads: impl Fn() -> u64,
) -> Result<HistoryAudit> {
    let start = reads();
    let rows = queries
        .iter()
        .map(|spec| {
            let query = Query::exact(Some((spec.timeline.clone(), spec.lsn)), spec.key.clone())?;
            let result =
                match query.read_history(current, |timeline, lsn| historical(timeline, lsn)) {
                    Ok(result) => Observation::Read(result),
                    Err(Error::Scope(reason)) => Observation::Unavailable(reason),
                    Err(error) => return Err(error),
                };
            Ok(HistoryAnswer {
                label: spec.label.clone(),
                key: spec.key.clone(),
                result,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(HistoryAudit {
        rows,
        journal_reads: reads().saturating_sub(start),
    })
}
