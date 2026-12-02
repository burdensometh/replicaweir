use crate::{
    Error, Result,
    codec::{self, Lines},
    model::{self, Lsn, Point, Snapshot, TimelineId},
};
use std::{fmt::Write, ops::Bound};

pub const MAX_READ_ROWS: usize = 64;

#[derive(Debug, Clone)]
pub struct Query {
    at: Option<(TimelineId, Lsn)>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    limit: usize,
}

impl Query {
    pub fn new(
        at: Option<(TimelineId, Lsn)>,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Self> {
        for key in [lower.as_ref(), upper.as_ref()].into_iter().flatten() {
            model::validate_key(key)?;
        }
        if lower
            .as_ref()
            .zip(upper.as_ref())
            .is_some_and(|(low, high)| low > high)
        {
            return Err(Error::Invalid("read lower key exceeds upper key".into()));
        }
        if !(1..=MAX_READ_ROWS).contains(&limit) {
            return Err(Error::Invalid(format!(
                "read limit must be 1..={MAX_READ_ROWS}"
            )));
        }
        Ok(Self {
            at,
            lower,
            upper,
            limit,
        })
    }

    pub fn exact(at: Option<(TimelineId, Lsn)>, key: Vec<u8>) -> Result<Self> {
        Self::new(at, Some(key.clone()), Some(key), 1)
    }

    pub fn at(&self) -> Option<(&TimelineId, Lsn)> {
        self.at.as_ref().map(|(timeline, lsn)| (timeline, *lsn))
    }

    pub fn read_from(
        &self,
        latest: &Snapshot,
        historical: impl FnOnce(Lsn) -> Result<Snapshot>,
    ) -> Result<ReadResult> {
        if let Some((timeline, lsn)) = self.at() {
            latest.point.require_timeline(timeline)?;
            if lsn != latest.point.lsn {
                return self.read(&historical(lsn)?);
            }
        }
        self.read(latest)
    }

    /// Like `read_from`, but the historical resolver also receives the queried
    /// timeline so a forked primary can serve an inherited ancestor point.
    pub fn read_history(
        &self,
        latest: &Snapshot,
        historical: impl FnOnce(&TimelineId, Lsn) -> Result<Snapshot>,
    ) -> Result<ReadResult> {
        if let Some((timeline, lsn)) = self.at() {
            if timeline != &latest.point.timeline {
                return self.read(&historical(timeline, lsn)?);
            }
            if lsn != latest.point.lsn {
                return self.read(&historical(timeline, lsn)?);
            }
        }
        self.read(latest)
    }

    fn accepts(&self, key: &[u8]) -> bool {
        self.lower
            .as_ref()
            .is_none_or(|bound| bound.as_slice() <= key)
            && self
                .upper
                .as_ref()
                .is_none_or(|bound| bound.as_slice() >= key)
    }

    pub(crate) fn describe(&self) -> String {
        let at = self.at.as_ref().map_or("-\t-".into(), |(timeline, lsn)| {
            format!("{timeline}\t{lsn}")
        });
        let bound = |value: &Option<Vec<u8>>| value.as_deref().map_or("-".into(), codec::hex);
        format!(
            "{at}\t{}\t{}\t{}\n",
            bound(&self.lower),
            bound(&self.upper),
            self.limit
        )
    }

    pub fn read(&self, view: &Snapshot) -> Result<ReadResult> {
        if let Some((timeline, lsn)) = self.at() {
            view.point.require_timeline(timeline)?;
            if lsn != view.point.lsn {
                return Err(Error::Scope("read returned the wrong history point".into()));
            }
        }
        let lower = self
            .lower
            .as_deref()
            .map_or(Bound::Unbounded, Bound::Included);
        let upper = self
            .upper
            .as_deref()
            .map_or(Bound::Unbounded, Bound::Included);
        let rows = view
            .rows
            .range::<[u8], _>((lower, upper))
            .take(self.limit)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Ok(ReadResult {
            point: view.point.clone(),
            rows,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadResult {
    pub point: Point,
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
}

impl ReadResult {
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.rows
            .binary_search_by(|(candidate, _)| candidate.as_slice().cmp(key))
            .ok()
            .map(|at| self.rows[at].1.as_slice())
    }

    pub fn verify(&self, query: &Query) -> Result<()> {
        if let Some((timeline, lsn)) = query.at() {
            self.point.require_timeline(timeline)?;
            if self.point.lsn != lsn {
                return Err(Error::Corrupt(
                    "reply returned a different read point".into(),
                ));
            }
        }
        if self.rows.len() > query.limit || self.rows.iter().any(|(key, _)| !query.accepts(key)) {
            return Err(Error::Corrupt(
                "reply contains rows beyond requested limits".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut body = format!(
            "RW-READ-v1\n{}\n{}\n",
            codec::point_fields(&self.point),
            self.rows.len()
        );
        for (key, value) in &self.rows {
            writeln!(body, "{}\t{}", codec::hex(key), codec::hex(value))
                .expect("writing to string");
        }
        codec::seal(&body)
    }

    pub(crate) fn decode(data: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(data)?;
        lines.tag("RW-READ-v1")?;
        let point = codec::tuple_point(lines.row()?)?;
        let count = codec::number::<usize>(lines.take()?, "read row count")?;
        if count > MAX_READ_ROWS {
            return Err(Error::Corrupt("read has too many rows".into()));
        }
        let mut rows = Vec::<(Vec<u8>, Vec<u8>)>::with_capacity(count);
        for _ in 0..count {
            let [key, value] = lines.row()?;
            let key = codec::unhex(key)?;
            let value = codec::unhex(value)?;
            model::validate_key(&key)?;
            model::validate_value(&value)?;
            if rows.last().is_some_and(|(prior, _)| prior >= &key) {
                return Err(Error::Corrupt(
                    "read result is not ordered by unique keys".into(),
                ));
            }
            rows.push((key, value));
        }
        lines.finish()?;
        Ok(Self { point, rows })
    }
}
