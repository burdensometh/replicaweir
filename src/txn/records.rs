use crate::{
    Error, Result,
    codec::{self, Digest, Lines},
    model::{self, Mutation, Point, TimelineId, validate_batch},
};
use std::fmt;

pub type PrepareDigest = Digest;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TxnId(String);

impl TxnId {
    pub fn new(value: &str) -> Result<Self> {
        let _: TimelineId = TimelineId::new(value)?;
        Ok(Self(value.to_string()))
    }
}

impl fmt::Display for TxnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Frontier of the transaction side log. Sequence zero with the zero digest is
/// the origin, analogous to an LSN-zero timeline origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SidePoint {
    pub seq: u64,
    pub chain: Digest,
}

impl Default for SidePoint {
    fn default() -> Self {
        Self {
            seq: 0,
            chain: Digest::default(),
        }
    }
}

impl fmt::Display for SidePoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.seq, self.chain)
    }
}

impl SidePoint {
    pub fn encode_fields(&self) -> String {
        format!("{}\t{}", self.seq, self.chain)
    }

    pub fn decode_fields(line: &str) -> Result<Self> {
        let [seq, chain] = codec::fields(line)?;
        Ok(Self {
            seq: codec::number(seq, "side sequence")?,
            chain: codec::parse_digest(chain)?,
        })
    }
}

impl From<&super::SideRecord> for SidePoint {
    fn from(record: &super::SideRecord) -> Self {
        Self {
            seq: record.seq(),
            chain: record.chain(),
        }
    }
}

/// FNV-1a digest over the canonical write-set of a prepared transaction. It
/// binds a transaction identity to its exact operations; a retry with any other
/// write-set cannot reuse the same transaction id.
pub fn write_set_digest(timeline: &TimelineId, txid: &TxnId, operations: &[Mutation]) -> Digest {
    let mut body = format!("RW-WRITESET-v1\n{timeline}\n{txid}\n{}\n", operations.len());
    for operation in operations {
        body.push_str(&operation.encode());
    }
    codec::digest(body.as_bytes())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepare {
    pub seq: u64,
    pub previous: Digest,
    pub chain: Digest,
    pub txid: TxnId,
    pub timeline: TimelineId,
    pub digest: Digest,
    /// True when this record is only a prepare shell: its write-set payload
    /// was stripped, so a node holding it cannot decide the transaction.
    pub shell: bool,
    pub operations: Vec<Mutation>,
}

impl Prepare {
    pub fn new(
        seq: u64,
        previous: Digest,
        txid: TxnId,
        timeline: TimelineId,
        operations: Vec<Mutation>,
    ) -> Result<Self> {
        Self::new_record(seq, previous, txid, timeline, operations, false)
    }

    /// Build a shell placeholder carrying the prepare identity and digest but
    /// none of the write-set operations.
    pub fn new_shell(
        seq: u64,
        previous: Digest,
        txid: TxnId,
        timeline: TimelineId,
        digest: Digest,
    ) -> Result<Self> {
        Self::new_record(seq, previous, txid, timeline, Vec::new(), true).map(|mut record| {
            record.digest = digest;
            record.chain = record.calculate_chain();
            record
        })
    }

    fn new_record(
        seq: u64,
        previous: Digest,
        txid: TxnId,
        timeline: TimelineId,
        operations: Vec<Mutation>,
        shell: bool,
    ) -> Result<Self> {
        if seq == 0 {
            return Err(Error::Invalid("side sequence zero is the origin".into()));
        }
        if shell {
            if !operations.is_empty() {
                return Err(Error::Invalid(
                    "a prepare shell must not carry operations".into(),
                ));
            }
        } else {
            validate_batch(&operations)?;
        }
        let digest = write_set_digest(&timeline, &txid, &operations);
        let mut record = Self {
            seq,
            previous,
            chain: Digest::default(),
            txid,
            timeline,
            digest,
            shell,
            operations,
        };
        record.chain = record.calculate_chain();
        Ok(record)
    }

    pub(crate) fn chain_body(&self) -> String {
        let mut out = format!(
            "RW-PREPARE-v1\n{seq}\t{previous}\n{txid}\n{timeline}\n{digest}\n{shell}\n{count}\n",
            seq = self.seq,
            previous = self.previous,
            txid = self.txid,
            timeline = self.timeline,
            digest = self.digest,
            shell = u8::from(self.shell),
            count = self.operations.len()
        );
        for operation in &self.operations {
            out.push_str(&operation.encode());
        }
        out
    }

    fn calculate_chain(&self) -> Digest {
        codec::extend(self.previous, self.chain_body().as_bytes())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = self.chain_body();
        body.push_str(&format!("chain\t{}\n", self.chain));
        codec::seal(&body)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-PREPARE-v1")?;
        let [seq, previous] = lines.row()?;
        let txid = TxnId::new(lines.take()?)?;
        let timeline = TimelineId::new(lines.take()?)?;
        let digest = codec::parse_digest(lines.take()?)?;
        let shell = match lines.take()? {
            "0" => false,
            "1" => true,
            other => return Err(Error::Corrupt(format!("invalid prepare shell flag {other:?}"))),
        };
        let count: usize = codec::number(lines.take()?, "operation count")?;
        if count > model::MAX_OPS {
            return Err(Error::Corrupt("invalid prepare operation count".into()));
        }
        if !shell && !(1..=model::MAX_OPS).contains(&count) {
            return Err(Error::Corrupt(
                "a full prepare must carry at least one operation".into(),
            ));
        }
        if shell && count != 0 {
            return Err(Error::Corrupt(
                "a prepare shell must not carry operations".into(),
            ));
        }
        let operations = (0..count)
            .map(|_| Mutation::decode(lines.take()?))
            .collect::<Result<Vec<_>>>()?;
        let [label, chain] = lines.row()?;
        if label != "chain" {
            return Err(Error::Corrupt("missing prepare chain".into()));
        }
        lines.finish()?;
        let seq = codec::number(seq, "side sequence")?;
        if seq == 0 {
            return Err(Error::Corrupt("prepare cannot use side sequence zero".into()));
        }
        let record = Self {
            seq,
            previous: codec::parse_digest(previous)?,
            chain: codec::parse_digest(chain)?,
            txid,
            timeline,
            digest,
            shell,
            operations,
        };
        if record.calculate_chain() != record.chain {
            return Err(Error::Corrupt("invalid prepare side chain".into()));
        }
        if !shell
            && write_set_digest(&record.timeline, &record.txid, &record.operations) != record.digest
        {
            return Err(Error::Corrupt(
                "prepare write-set digest does not cover its operations".into(),
            ));
        }
        Ok(record)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionKind {
    Commit,
    Abort,
}

impl DecisionKind {
    fn label(&self) -> &'static str {
        match self {
            Self::Commit => "commit",
            Self::Abort => "abort",
        }
    }

    fn parse(label: &str) -> Result<Self> {
        match label {
            "commit" => Ok(Self::Commit),
            "abort" => Ok(Self::Abort),
            _ => Err(Error::Corrupt(format!("unknown decision kind {label:?}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub seq: u64,
    pub previous: Digest,
    pub chain: Digest,
    pub txid: TxnId,
    /// Timeline on which the transaction was prepared.
    pub timeline: TimelineId,
    pub kind: DecisionKind,
    pub prepare_digest: Digest,
    /// Timeline on which a commit became visible. It can differ from the
    /// prepare timeline when a prepared transaction is decided after a fork.
    pub commit_timeline: Option<TimelineId>,
    /// Set for a commit: the point of the WAL batch that publishes the
    /// write-set. Aborts store the placeholder sequence zero.
    pub commit_lsn: u64,
    pub commit_chain: Digest,
    /// Commit clock captured in the WAL batch, retained so an interrupted
    /// commit can rebuild the byte-identical batch during roll-forward.
    pub commit_ms: u64,
}

impl Decision {
    pub fn commit(
        seq: u64,
        previous: Digest,
        prepare: &Prepare,
        committed: &Point,
        commit_ms: u64,
    ) -> Result<Self> {
        if committed.lsn == 0 {
            return Err(Error::Invalid("a commit cannot land at the origin".into()));
        }
        Self::new(
            seq,
            previous,
            prepare,
            DecisionKind::Commit,
            Some(committed),
            commit_ms,
        )
    }

    pub fn abort(seq: u64, previous: Digest, prepare: &Prepare) -> Result<Self> {
        Self::new(seq, previous, prepare, DecisionKind::Abort, None, 0)
    }

    fn new(
        seq: u64,
        previous: Digest,
        prepare: &Prepare,
        kind: DecisionKind,
        committed: Option<&Point>,
        commit_ms: u64,
    ) -> Result<Self> {
        if seq == 0 {
            return Err(Error::Invalid("side sequence zero is the origin".into()));
        }
        let (commit_timeline, commit_lsn, commit_chain, commit_ms) = match (kind, committed) {
            (DecisionKind::Commit, Some(point)) => (
                Some(point.timeline.clone()),
                point.lsn,
                point.chain,
                commit_ms,
            ),
            (DecisionKind::Abort, None) => (None, 0, Digest::default(), 0),
            _ => return Err(Error::Invalid("decision payload disagrees with its kind".into())),
        };
        let mut record = Self {
            seq,
            previous,
            chain: Digest::default(),
            txid: prepare.txid.clone(),
            timeline: prepare.timeline.clone(),
            kind,
            prepare_digest: prepare.digest,
            commit_timeline,
            commit_lsn,
            commit_chain,
            commit_ms,
        };
        record.chain = record.calculate_chain();
        Ok(record)
    }

    pub fn committed_point(&self) -> Result<Point> {
        match (&self.kind, &self.commit_timeline) {
            (DecisionKind::Commit, Some(timeline)) => Ok(Point {
                timeline: timeline.clone(),
                lsn: self.commit_lsn,
                chain: self.commit_chain,
            }),
            _ => Err(Error::Conflict(
                "aborted transaction has no committed point".into(),
            )),
        }
    }

    pub(crate) fn chain_body(&self) -> String {
        let commit_timeline = self
            .commit_timeline
            .as_ref()
            .map_or("-".to_string(), ToString::to_string);
        format!(
            "RW-DECISION-v1\n{seq}\t{previous}\n{txid}\n{timeline}\n{kind}\t{digest}\t{commit_timeline}\t{lsn}\t{chain}\t{clock}\n",
            seq = self.seq,
            previous = self.previous,
            txid = self.txid,
            timeline = self.timeline,
            kind = self.kind.label(),
            digest = self.prepare_digest,
            lsn = self.commit_lsn,
            chain = self.commit_chain,
            clock = self.commit_ms
        )
    }

    fn calculate_chain(&self) -> Digest {
        codec::extend(self.previous, self.chain_body().as_bytes())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = self.chain_body();
        body.push_str(&format!("chain\t{}\n", self.chain));
        codec::seal(&body)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-DECISION-v1")?;
        let [seq, previous] = lines.row()?;
        let txid = TxnId::new(lines.take()?)?;
        let timeline = TimelineId::new(lines.take()?)?;
        let [kind, digest, commit_timeline, lsn, chain, clock] = lines.row()?;
        let [label, side_chain] = lines.row()?;
        if label != "chain" {
            return Err(Error::Corrupt("missing decision chain".into()));
        }
        lines.finish()?;
        let seq = codec::number(seq, "side sequence")?;
        if seq == 0 {
            return Err(Error::Corrupt("decision cannot use side sequence zero".into()));
        }
        let commit_timeline = if commit_timeline == "-" {
            None
        } else {
            Some(TimelineId::new(commit_timeline)?)
        };
        let record = Self {
            seq,
            previous: codec::parse_digest(previous)?,
            chain: codec::parse_digest(side_chain)?,
            txid,
            timeline,
            kind: DecisionKind::parse(kind)?,
            prepare_digest: codec::parse_digest(digest)?,
            commit_timeline,
            commit_lsn: codec::number(lsn, "commit LSN")?,
            commit_chain: codec::parse_digest(chain)?,
            commit_ms: codec::number(clock, "commit clock")?,
        };
        if record.calculate_chain() != record.chain {
            return Err(Error::Corrupt("invalid decision side chain".into()));
        }
        match record.kind {
            DecisionKind::Commit
                if record.commit_lsn == 0 || record.commit_timeline.is_none() =>
            {
                Err(Error::Corrupt("commit decision lacks a WAL point".into()))
            }
            DecisionKind::Abort
                if record.commit_lsn != 0
                    || record.commit_chain != Digest::default()
                    || record.commit_timeline.is_some() =>
            {
                Err(Error::Corrupt(
                    "abort decision carries a commit point".into(),
                ))
            }
            _ => Ok(record),
        }
    }
}
