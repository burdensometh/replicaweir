use crate::{
    Error, Result,
    codec::Digest,
    model::{Lsn, Point},
    primary::Primary,
    standby::Standby,
};
use std::{collections::BTreeSet, fmt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Comparison {
    Incomparable {
        reason: String,
        source: Point,
        replica: Point,
    },
    Compared {
        at: Point,
        source_head: Point,
        source_digest: Digest,
        replica_digest: Digest,
        changed: usize,
        only_source: usize,
        only_replica: usize,
        examples: Vec<Vec<u8>>,
    },
}

impl fmt::Display for Comparison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomparable {
                reason,
                source,
                replica,
            } => {
                write!(f, "incomparable={reason} source={source} replica={replica}")
            }
            Self::Compared {
                at,
                source_head,
                source_digest,
                replica_digest,
                changed,
                only_source,
                only_replica,
                examples,
            } => {
                write!(
                    f,
                    "at={at} source_head={source_head} source_digest={source_digest} replica_digest={replica_digest} changed={changed} only_source={only_source} only_replica={only_replica}"
                )?;
                for key in examples {
                    write!(f, "\nkey={}", crate::codec::hex(key))?;
                }
                Ok(())
            }
        }
    }
}

pub fn compare(source: &Primary, replica: &Standby, at: Option<Lsn>) -> Result<Comparison> {
    let source_head = source.status().head;
    let replica_head = replica.progress().applied;
    let incomparable = |reason| Comparison::Incomparable {
        reason,
        source: source_head.clone(),
        replica: replica_head.clone(),
    };
    if source_head.timeline != replica_head.timeline {
        return Ok(incomparable("different-timelines".into()));
    }
    // With the default cutoff, an ahead or lagged replica still compares at
    // the latest history point visible to both sides.
    let cutoff = at.unwrap_or(replica_head.lsn.min(source_head.lsn));
    let left = match source.snapshot_at(cutoff) {
        Ok(snapshot) => snapshot,
        Err(Error::Scope(reason)) => return Ok(incomparable(format!("source {reason}"))),
        Err(error) => return Err(error),
    };
    let right = match replica.snapshot_at(cutoff) {
        Ok(snapshot) => snapshot,
        Err(Error::Scope(reason)) => return Ok(incomparable(format!("replica {reason}"))),
        Err(error) => return Err(error),
    };
    if left.point != right.point {
        return Ok(incomparable(format!("different-history-at-{cutoff}")));
    }
    // A range-limited standby intentionally omits rows outside its fixed
    // interval. Restrict the full source view to the same coverage so normal
    // un-replicated rows never count as differences.
    let coverage = replica.coverage();
    let left_rows = coverage.filter_rows(&left.rows);
    let right_rows = coverage.filter_rows(&right.rows);
    let keys: BTreeSet<_> = left_rows.keys().chain(right_rows.keys()).collect();
    let mut changed = 0;
    let mut only_source = 0;
    let mut only_replica = 0;
    let mut examples = Vec::new();
    for key in keys {
        match (left_rows.get(key), right_rows.get(key)) {
            (Some(left), Some(right)) if left == right => continue,
            (Some(_), Some(_)) => changed += 1,
            (Some(_), None) => only_source += 1,
            (None, Some(_)) => only_replica += 1,
            (None, None) => unreachable!("key union"),
        }
        if examples.len() < 16 {
            examples.push(key.clone());
        }
    }
    Ok(Comparison::Compared {
        at: left.point.clone(),
        source_head,
        changed,
        only_source,
        only_replica,
        source_digest: crate::model::row_digest(&left_rows),
        replica_digest: crate::model::row_digest(&right_rows),
        examples,
    })
}
