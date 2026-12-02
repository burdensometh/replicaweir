use crate::{
    Error, Result,
    codec::{self, Digest, Lines},
};
use std::{
    collections::BTreeMap,
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

pub type Lsn = u64;
pub type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
pub const MAX_KEY: usize = 512;
pub const MAX_VALUE: usize = 65_536;
pub const MAX_OPS: usize = 1024;
pub const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_ID: usize = 80;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimelineId(String);

impl TimelineId {
    pub fn new(value: impl AsRef<str>) -> Result<Self> {
        let value = value.as_ref();
        if value.is_empty()
            || value.len() > MAX_ID
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(Error::Invalid(format!(
                "invalid timeline identifier {value:?}"
            )));
        }
        Ok(Self(value.to_string()))
    }
}

impl fmt::Display for TimelineId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Point {
    pub timeline: TimelineId,
    pub lsn: Lsn,
    pub chain: Digest,
}

impl Point {
    pub fn origin(timeline: TimelineId) -> Self {
        let chain = codec::digest(format!("replicaweir-origin-v1\t{timeline}\n").as_bytes());
        Self {
            timeline,
            lsn: 0,
            chain,
        }
    }

    pub fn next_lsn(&self) -> Result<Lsn> {
        self.lsn
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("LSN space exhausted".into()))
    }

    pub fn require_timeline(&self, timeline: &TimelineId) -> Result<()> {
        if &self.timeline != timeline {
            return Err(Error::Scope(format!(
                "expected timeline {timeline}, found {}",
                self.timeline
            )));
        }
        Ok(())
    }
}

impl fmt::Display for Point {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.timeline, self.lsn, self.chain)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

impl Mutation {
    pub fn apply(&self, rows: &mut Rows) {
        match self {
            Self::Put(key, value) => {
                rows.insert(key.clone(), value.clone());
            }
            Self::Delete(key) => {
                rows.remove(key);
            }
        }
    }

    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put(key, _) | Self::Delete(key) => key,
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_key(self.key())?;
        if let Self::Put(_, value) = self {
            validate_value(value)?;
        }
        Ok(())
    }

    pub fn encode(&self) -> String {
        match self {
            Self::Put(key, value) => format!("put\t{}\t{}\n", codec::hex(key), codec::hex(value)),
            Self::Delete(key) => format!("delete\t{}\n", codec::hex(key)),
        }
    }

    pub fn decode(line: &str) -> Result<Self> {
        let result = match line.split('\t').next() {
            Some("put") => {
                let [_, key, value] = codec::fields(line)?;
                Self::Put(codec::unhex(key)?, codec::unhex(value)?)
            }
            Some("delete") => {
                let [_, key] = codec::fields(line)?;
                Self::Delete(codec::unhex(key)?)
            }
            _ => return Err(Error::Corrupt("unknown row operation".into())),
        };
        result.validate()?;
        Ok(result)
    }

    fn encoded_size(&self) -> usize {
        match self {
            Self::Put(key, value) => 6 + 2 * (key.len() + value.len()),
            Self::Delete(key) => 8 + 2 * key.len(),
        }
    }
}

pub fn validate_key(key: &[u8]) -> Result<()> {
    if !(1..=MAX_KEY).contains(&key.len()) {
        return Err(Error::Invalid(format!(
            "key must contain 1..={MAX_KEY} bytes"
        )));
    }
    Ok(())
}

pub fn validate_value(value: &[u8]) -> Result<()> {
    if value.len() > MAX_VALUE {
        return Err(Error::Invalid(format!("value exceeds {MAX_VALUE} bytes")));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub point: Point,
    pub previous: Digest,
    pub committed_ms: u64,
    pub operations: Vec<Mutation>,
    /// Set when this batch publishes a previously prepared transaction.
    /// Ordinary commits leave it empty and keep the historical v1 encoding.
    pub transaction: Option<TxnRef>,
}

/// Reference from a committed batch back to its prepared transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRef {
    pub txid: String,
    pub digest: Digest,
}

impl Batch {
    pub fn new(previous: &Point, committed_ms: u64, operations: Vec<Mutation>) -> Result<Self> {
        Self::new_transaction(previous, committed_ms, operations, None)
    }

    pub fn new_transaction(
        previous: &Point,
        committed_ms: u64,
        operations: Vec<Mutation>,
        transaction: Option<TxnRef>,
    ) -> Result<Self> {
        validate_batch(&operations)?;
        let mut batch = Self {
            point: Point {
                timeline: previous.timeline.clone(),
                lsn: previous.next_lsn()?,
                chain: Digest::default(),
            },
            previous: previous.chain,
            committed_ms,
            operations,
            transaction,
        };
        batch.point.chain = batch.calculate_chain();
        Ok(batch)
    }

    fn body(&self) -> String {
        let mut out = format!(
            "RW-BATCH-v1\n{}\t{}\t{}\t{}\t{}\n",
            self.point.timeline,
            self.point.lsn,
            self.previous,
            self.committed_ms,
            self.operations.len()
        );
        for operation in &self.operations {
            out.push_str(&operation.encode());
        }
        if let Some(reference) = &self.transaction {
            out.push_str(&format!(
                "txn\t{}\t{}\n",
                codec::hex(reference.txid.as_bytes()),
                reference.digest
            ));
        }
        out
    }

    fn calculate_chain(&self) -> Digest {
        codec::extend(self.previous, self.body().as_bytes())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = self.body();
        body.push_str(&format!("chain\t{}\n", self.point.chain));
        codec::seal(&body)
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        if data.len() > MAX_BATCH_BYTES {
            return Err(Error::Corrupt("batch exceeds v1 byte budget".into()));
        }
        let mut lines = Lines::new(data)?;
        lines.tag("RW-BATCH-v1")?;
        let [timeline, lsn, previous, clock, count] = lines.row()?;
        let count: usize = codec::number(count, "operation count")?;
        if !(1..=MAX_OPS).contains(&count) {
            return Err(Error::Corrupt("invalid operation count".into()));
        }
        let operations = (0..count)
            .map(|_| Mutation::decode(lines.take()?))
            .collect::<Result<Vec<_>>>()?;
        // Optional extension lines (currently only the prepared-transaction
        // reference) precede the chain line. Plain batches keep the old layout.
        let mut transaction = None;
        let chain = loop {
            let line = lines.take()?;
            let label = line.split('\t').next().unwrap_or_default();
            if label == "chain" {
                let [_, value] = codec::fields(line)?;
                break codec::parse_digest(value)?;
            }
            if label != "txn" {
                return Err(Error::Corrupt("unknown batch extension".into()));
            }
            if transaction.is_some() {
                return Err(Error::Corrupt("duplicate transaction reference".into()));
            }
            let [_, txid, digest] = codec::fields(line)?;
            let txid = String::from_utf8(codec::unhex(txid)?)
                .map_err(|_| Error::Corrupt("transaction id is not UTF-8".into()))?;
            let _ = crate::txn::TxnId::new(&txid)?;
            transaction = Some(TxnRef {
                txid,
                digest: codec::parse_digest(digest)?,
            });
        };
        lines.finish()?;
        let batch = Self {
            point: Point {
                timeline: TimelineId::new(timeline)?,
                lsn: codec::number(lsn, "LSN")?,
                chain,
            },
            previous: codec::parse_digest(previous)?,
            committed_ms: codec::number(clock, "commit clock")?,
            operations,
            transaction,
        };
        if batch.point.lsn == 0 || batch.calculate_chain() != batch.point.chain {
            return Err(Error::Corrupt(format!("invalid chain at {}", batch.point)));
        }
        Ok(batch)
    }

    pub fn follows(&self, previous: &Point) -> Result<()> {
        self.point.require_timeline(&previous.timeline)?;
        if self.point.lsn != previous.next_lsn()? || self.previous != previous.chain {
            return Err(Error::Conflict(format!(
                "{} does not follow {previous}",
                self.point
            )));
        }
        Ok(())
    }

    pub fn apply(&self, rows: &mut Rows) {
        for operation in &self.operations {
            operation.apply(rows);
        }
    }
}

pub(crate) fn validate_batch(operations: &[Mutation]) -> Result<()> {
    if !(1..=MAX_OPS).contains(&operations.len()) {
        return Err(Error::Invalid(format!(
            "batch must contain 1..={MAX_OPS} operations"
        )));
    }
    let mut size = 512;
    for operation in operations {
        operation.validate()?;
        size += operation.encoded_size();
        if size > MAX_BATCH_BYTES {
            return Err(Error::Invalid("batch exceeds v1 byte budget".into()));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub point: Point,
    pub rows: Rows,
}

impl Snapshot {
    pub fn empty(timeline: TimelineId) -> Self {
        Self {
            point: Point::origin(timeline),
            rows: Rows::new(),
        }
    }

    pub fn advance(&mut self, batch: &Batch) -> Result<()> {
        batch.follows(&self.point)?;
        batch.apply(&mut self.rows);
        self.point = batch.point.clone();
        Ok(())
    }

    pub fn row_digest(&self) -> Digest {
        row_digest(&self.rows)
    }
}

pub fn row_digest(rows: &Rows) -> Digest {
    let mut hash = codec::digest(b"RW-ROWS-v1\n");
    for (key, value) in rows {
        hash = extend_row_digest(hash, key, value);
    }
    hash
}

pub(crate) fn extend_row_digest(mut hash: Digest, key: &[u8], value: &[u8]) -> Digest {
    hash = codec::extend(hash, &(key.len() as u64).to_be_bytes());
    hash = codec::extend(hash, key);
    hash = codec::extend(hash, &(value.len() as u64).to_be_bytes());
    codec::extend(hash, value)
}

pub fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| {
            u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
        })
}
