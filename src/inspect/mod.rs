mod archive;
mod history;
mod live;
mod query;
mod reconcile;
mod samples;

pub use archive::{ArchiveKind, ArchiveReport, verify_archive};
pub use history::{
    HistoryAnswer, HistoryAudit, HistoryQuery, Observation, audit_history, load_history_queries,
};
pub use live::{Page, PageRequest, compare_live, row_digest_at};
pub use query::{MAX_READ_ROWS, Query, ReadResult};
pub use reconcile::{Comparison, compare};
pub use samples::{
    Attribution, AttributionStatus, Sample, attribute, parse_samples, sample_record,
};

use crate::{
    Error, Result,
    model::Point,
    seed::{self, ChunkState, SeedReport},
    transport::Client,
};
use std::{fmt, path::Path};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lag {
    pub source: Point,
    pub durable: Point,
    pub applied: Point,
    pub due_to_receive: u64,
    pub due_to_apply: u64,
    pub latest_sample: Latency,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Latency {
    Measured(u64),
    ClockBehind { by_ms: u64 },
    SeedOrBase,
}

impl fmt::Display for Latency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Measured(ms) => write!(f, "{ms}ms"),
            Self::ClockBehind { by_ms } => write!(f, "clock-behind:{by_ms}ms"),
            Self::SeedOrBase => f.write_str("seed-or-base"),
        }
    }
}

pub fn lag(source: Client, replica: Client) -> Result<Lag> {
    let progress = replica.standby_status()?;
    let status = source.primary_status()?;
    progress.durable.require_timeline(&status.head.timeline)?;
    if progress.durable.lsn > status.head.lsn
        || source.point(progress.durable.lsn)? != progress.durable
        || source.point(progress.applied.lsn)? != progress.applied
    {
        return Err(Error::Conflict(
            "replica lag has no verified source prefix".into(),
        ));
    }
    let latest_sample =
        if progress.applied.lsn == progress.base.lsn || progress.applied.lsn == status.base.lsn {
            Latency::SeedOrBase
        } else {
            let batch = source.batch(progress.applied.lsn)?;
            if batch.point != progress.applied {
                return Err(Error::Conflict(
                    "latency batch has a different identity".into(),
                ));
            }
            latency(batch.committed_ms, progress.last_applied_ms)
        };
    Ok(Lag {
        due_to_receive: status.head.lsn - progress.durable.lsn,
        due_to_apply: progress.pending(),
        source: status.head,
        durable: progress.durable,
        applied: progress.applied,
        latest_sample,
    })
}

pub fn latency(committed_ms: u64, applied_ms: u64) -> Latency {
    match applied_ms.checked_sub(committed_ms) {
        Some(ms) => Latency::Measured(ms),
        None => Latency::ClockBehind {
            by_ms: committed_ms - applied_ms,
        },
    }
}

pub fn seed_report(path: &Path) -> Result<SeedReport> {
    seed::check(path)
}

pub fn format_seed(report: &SeedReport) -> String {
    let mut output = format!(
        "point={} rows={} chunks={} complete={}",
        report.manifest.point,
        report.manifest.row_count,
        report.manifest.chunks.len(),
        report.complete()
    );
    for (info, state) in report.manifest.chunks.iter().zip(&report.chunks) {
        let status = match state {
            ChunkState::Verified => "verified".to_string(),
            ChunkState::Missing => "missing".to_string(),
            ChunkState::Invalid(reason) => format!("invalid:{reason}"),
        };
        output.push_str(&format!(
            "\nchunk={} rows={} bytes={} status={status}",
            info.index, info.rows, info.bytes
        ));
    }
    for extra in &report.extra {
        output.push_str(&format!("\nextra={extra}"));
    }
    if let Some(error) = &report.closure_error {
        output.push_str(&format!("\nclosure={error}"));
    }
    output
}
