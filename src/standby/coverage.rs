use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    inspect::Query,
    model::{Rows, Snapshot},
};
use std::{
    cmp::Ordering,
    fmt,
    ops::Bound,
    path::Path,
};

/// Fixed inclusive key interval materialized by a standby. Bounds of `None`
/// leave that side open. The coverage is chosen once at initialization and is
/// immutable for the life of the node; reopening a directory reads it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Coverage {
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
}

impl Coverage {
    pub fn new(lower: Option<Vec<u8>>, upper: Option<Vec<u8>>) -> Result<Self> {
        for key in [lower.as_ref(), upper.as_ref()].into_iter().flatten() {
            crate::model::validate_key(key)?;
        }
        if lower
            .as_ref()
            .zip(upper.as_ref())
            .is_some_and(|(low, high)| low > high)
        {
            return Err(Error::Invalid("coverage lower key exceeds upper key".into()));
        }
        Ok(Self { lower, upper })
    }

    /// A coverage with no bound on either side, i.e. a full materialization.
    pub fn full() -> Self {
        Self {
            lower: None,
            upper: None,
        }
    }

    pub fn is_full(&self) -> bool {
        self.lower.is_none() && self.upper.is_none()
    }

    /// Every key inside the interval is materialized; anything outside is
    /// intentionally absent rather than a replication difference.
    pub fn contains(&self, key: &[u8]) -> bool {
        self.lower.as_deref().is_none_or(|low| low <= key)
            && self.upper.as_deref().is_none_or(|high| key <= high)
    }

    fn range_bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let lower = self.lower.as_deref().map_or(Bound::Unbounded, Bound::Included);
        let upper = self.upper.as_deref().map_or(Bound::Unbounded, Bound::Included);
        (lower, upper)
    }

    /// A view whose rows are restricted to the covered interval. The history
    /// point is untouched: even batches that mutate no covered row advance it.
    pub fn view(&self, snapshot: &Snapshot) -> Snapshot {
        let mut rows = Rows::new();
        let (lower, upper) = self.range_bounds();
        for (key, value) in snapshot.rows.range::<[u8], _>((lower, upper)) {
            rows.insert(key.clone(), value.clone());
        }
        Snapshot {
            point: snapshot.point.clone(),
            rows,
        }
    }

    /// Restrict an arbitrary row map to the interval. Used to align a full
    /// source snapshot with a range-limited standby during reconciliation.
    pub fn filter_rows(&self, rows: &Rows) -> Rows {
        let mut filtered = Rows::new();
        let (lower, upper) = self.range_bounds();
        for (key, value) in rows.range::<[u8], _>((lower, upper)) {
            filtered.insert(key.clone(), value.clone());
        }
        filtered
    }

    /// Check that a read query only asks for keys the standby materializes.
    /// Queries partially overlapping the interval still answer their
    /// intersection; only requests with no possible covered key are refused.
    pub fn check_query(&self, query: &Query) -> Result<()> {
        if let Some(upper) = &self.upper
            && query
                .lower()
                .is_some_and(|low| low.as_slice().cmp(upper.as_slice()) == Ordering::Greater)
        {
            return Err(Error::Scope(format!(
                "read lower key {} is outside standby coverage {}",
                codec::hex(query.lower().expect("presence checked")),
                self
            )));
        }
        if let Some(lower) = &self.lower
            && query
                .upper()
                .is_some_and(|high| high.as_slice().cmp(lower.as_slice()) == Ordering::Less)
        {
            return Err(Error::Scope(format!(
                "read upper key {} is outside standby coverage {}",
                codec::hex(query.upper().expect("presence checked")),
                self
            )));
        }
        Ok(())
    }

    pub fn create(&self, root: &Path) -> Result<()> {
        disk::publish(&root.join("coverage.v1"), &self.encode())
    }

    /// Read the coverage record from a standby node directory.
    pub fn read(root: &Path) -> Result<Self> {
        Self::decode(&disk::read(&root.join("coverage.v1"), 2048)?)
    }

    /// Read a coverage record from an explicit record file.
    pub fn read_file(path: &Path) -> Result<Self> {
        Self::decode(&disk::read(path, 2048)?)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let bound = |value: &Option<Vec<u8>>| value.as_deref().map_or("-".into(), codec::hex);
        codec::seal(&format!(
            "RW-COVERAGE-v1\n{}\n{}\n",
            bound(&self.lower),
            bound(&self.upper)
        ))
    }

    pub(crate) fn decode(data: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(data)?;
        lines.tag("RW-COVERAGE-v1")?;
        let lower = bound(lines.take()?)?;
        let upper = bound(lines.take()?)?;
        lines.finish()?;
        Self::new(lower, upper)
    }
}

impl fmt::Display for Coverage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bound = |value: &Option<Vec<u8>>| value.as_deref().map_or("-".into(), codec::hex);
        write!(f, "[{}, {}]", bound(&self.lower), bound(&self.upper))
    }
}

fn bound(text: &str) -> Result<Option<Vec<u8>>> {
    if text == "-" {
        Ok(None)
    } else {
        Ok(Some(codec::unhex(text)?))
    }
}
