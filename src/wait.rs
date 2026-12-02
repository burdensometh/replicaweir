//! Bounded read-after-write waits for a standby.
//!
//! A write lands on the primary and returns its [`Point`]. The caller asks a
//! standby to wait until its *applied* frontier reaches that minimum point on
//! the same timeline, then serves the row query from the single visible
//! snapshot at the reached frontier. A batch that is only durable in the
//! inbox does not satisfy the wait.
//!
//! The server-side wait parks on a condition variable paired with the replica
//! state mutex, so the mutex is released while waiting and other connections
//! can run `apply` and ordinary reads.

use crate::{
    Error, Result,
    codec::{self, Lines},
    inspect::Query,
    model::{Point, TimelineId},
    standby::Progress,
};
use std::time::Duration;

/// Upper bound for a single wait request. Tests and operators use short
/// deadlines; the cap keeps a misconfigured request from parking a connection
/// forever.
pub const MAX_WAIT_TIMEOUT_MS: u64 = 300_000;

/// A read-wait request: the floor point, the deadline and the row query.
#[derive(Debug, Clone)]
pub struct WaitRead {
    /// The lowest applied point (same timeline) that must be visible.
    pub minimum: Point,
    /// Maximum time to wait for the applied frontier to reach [`Self::minimum`].
    pub timeout: Duration,
    /// Row selection executed against the snapshot that satisfies the floor.
    pub query: Query,
}

impl WaitRead {
    pub fn new(minimum: Point, timeout: Duration, query: Query) -> Result<Self> {
        let timeout_ms = timeout.as_millis();
        if timeout_ms > u128::from(MAX_WAIT_TIMEOUT_MS) {
            return Err(Error::Invalid(format!(
                "read-wait timeout must be at most {MAX_WAIT_TIMEOUT_MS} ms"
            )));
        }
        Ok(Self {
            minimum,
            timeout,
            query,
        })
    }

    pub fn timeout_ms(&self) -> u64 {
        self.timeout.as_millis().min(u128::from(u64::MAX)) as u64
    }

    /// Wire details after the `read-wait` command token:
    /// the minimum point, the relative deadline in milliseconds and the
    /// ordinary query description.
    pub fn details(&self) -> String {
        format!(
            "{}\n{}\n{}",
            codec::point_fields(&self.minimum),
            self.timeout_ms(),
            self.query.describe()
        )
    }

    pub fn parse(lines: &mut Lines<'_>) -> Result<Self> {
        let minimum = codec::tuple_point(lines.row()?)?;
        let timeout_ms = codec::number(lines.take()?, "wait timeout milliseconds")?;
        if timeout_ms > MAX_WAIT_TIMEOUT_MS {
            return Err(Error::Invalid(format!(
                "read-wait timeout must be at most {MAX_WAIT_TIMEOUT_MS} ms"
            )));
        }
        let [timeline, lsn, lower_hex, upper_hex, limit] = lines.row()?;
        let at = match (timeline, lsn) {
            ("-", "-") => None,
            (timeline, lsn) => Some((TimelineId::new(timeline)?, codec::number(lsn, "read LSN")?)),
        };
        let lower = if lower_hex == "-" {
            None
        } else {
            Some(codec::unhex(lower_hex)?)
        };
        let upper = if upper_hex == "-" {
            None
        } else {
            Some(codec::unhex(upper_hex)?)
        };
        let query = Query::new(at, lower, upper, codec::number(limit, "read limit")?)?;
        Ok(Self {
            minimum,
            timeout: Duration::from_millis(timeout_ms),
            query,
        })
    }
}

/// What the wait loop observes at one check of the applied frontier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitVerdict {
    /// The applied frontier reaches the floor (identity verified by the caller
    /// when the frontier moved past the floor LSN).
    Ready,
    /// Same timeline, but the applied LSN is still below the floor.
    Waiting,
    /// The request names a different timeline; the wait must end immediately.
    WrongTimeline { requested: Point, current: Point },
    /// Same timeline id but the floor point is not the replica's history
    /// (for example a different chain at the same LSN). It can never converge.
    DifferentHistory { requested: Point, current: Point },
}

/// Classify the current progress against the requested floor.
pub fn verdict(minimum: &Point, progress: &Progress) -> WaitVerdict {
    let applied = &progress.applied;
    if applied.timeline != minimum.timeline {
        return WaitVerdict::WrongTimeline {
            requested: minimum.clone(),
            current: applied.clone(),
        };
    }
    if applied.lsn < minimum.lsn {
        return WaitVerdict::Waiting;
    }
    if applied.lsn == minimum.lsn && applied.chain != minimum.chain {
        return WaitVerdict::DifferentHistory {
            requested: minimum.clone(),
            current: applied.clone(),
        };
    }
    WaitVerdict::Ready
}

/// Error returned when the deadline expires before the floor is applied.
/// The message always carries both the requested point and the current
/// applied point so operators and clients can report the gap.
pub fn timeout_error(minimum: &Point, applied: &Point, timeout: Duration) -> Error {
    Error::WaitTimeout {
        requested: minimum.clone(),
        applied: applied.clone(),
        timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
    }
}

/// Error returned immediately when the request belongs to another timeline.
pub fn timeline_error(requested: &Point, current: &Point) -> Error {
    Error::Scope(format!(
        "read-wait request {requested} belongs to another timeline \
         (requested timeline {}, service timeline {}); current applied point {current}",
        requested.timeline, current.timeline
    ))
}

/// Error returned when the floor point conflicts with the replica's history.
pub fn history_error(requested: &Point, current: &Point) -> Error {
    Error::Conflict(format!(
        "read-wait request {requested} is not part of the standby history; \
         current applied point {current}"
    ))
}
