mod records;

pub use records::{Decision, DecisionKind, Prepare, PrepareDigest, SidePoint, TxnId, write_set_digest};

use crate::{
    Error, Result, disk,
    model::{Point, TimelineId},
};
use std::{
    cell::Cell,
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

const EXTENSION: &str = ".txn";
pub const MAX_SIDE_WINDOW: usize = 15;
const MAX_RECORD_BYTES: usize = 4 * 1024 * 1024;
/// Number of unresolved prepares retained in a bootstrap seed.
pub const MAX_SEED_PREPARES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SideRecord {
    Prepare(Prepare),
    Decision(Decision),
}

impl SideRecord {
    pub fn seq(&self) -> u64 {
        match self {
            Self::Prepare(record) => record.seq,
            Self::Decision(record) => record.seq,
        }
    }

    pub fn previous(&self) -> crate::codec::Digest {
        match self {
            Self::Prepare(record) => record.previous,
            Self::Decision(record) => record.previous,
        }
    }

    pub fn chain(&self) -> crate::codec::Digest {
        match self {
            Self::Prepare(record) => record.chain,
            Self::Decision(record) => record.chain,
        }
    }

    pub fn txid(&self) -> &TxnId {
        match self {
            Self::Prepare(record) => &record.txid,
            Self::Decision(record) => &record.txid,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Prepare(record) => record.encode(),
            Self::Decision(record) => record.encode(),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let text = crate::codec::open(bytes)?;
        let tag = text.lines().next().unwrap_or_default();
        match tag {
            "RW-PREPARE-v1" => Ok(Self::Prepare(Prepare::decode(bytes)?)),
            "RW-DECISION-v1" => Ok(Self::Decision(Decision::decode(bytes)?)),
            _ => Err(Error::Corrupt("unknown transaction side record".into())),
        }
    }

    fn chain_body(&self) -> String {
        match self {
            Self::Prepare(record) => record.chain_body(),
            Self::Decision(record) => record.chain_body(),
        }
    }

    fn calculate_chain(&self) -> crate::codec::Digest {
        crate::codec::extend(self.previous(), self.chain_body().as_bytes())
    }
}

fn record_name(seq: u64) -> String {
    format!("{seq:020}{EXTENSION}")
}

fn parse_name(name: &str) -> Result<u64> {
    let digits = name
        .strip_suffix(EXTENSION)
        .ok_or_else(|| Error::Corrupt(format!("unexpected side record file {name}")))?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Corrupt(format!("invalid side record filename {name}")));
    }
    let seq = crate::codec::number(digits, "side sequence")?;
    if seq == 0 {
        return Err(Error::Corrupt("side sequence zero is reserved for origin".into()));
    }
    Ok(seq)
}

fn read_record(path: &Path) -> Result<SideRecord> {
    SideRecord::decode(&disk::read(path, MAX_RECORD_BYTES)?)
}

/// Immutable, append-only chain of prepare and decision records. It lives in a
/// separate `txn/` directory from the WAL, so prepared write-sets never appear
/// in a journal batch and can never be read as ordinary committed data.
pub struct SideLog {
    directory: PathBuf,
    points: BTreeMap<u64, crate::codec::Digest>,
    reads: Cell<u64>,
}

impl SideLog {
    pub fn create(directory: &Path) -> Result<()> {
        disk::make_dir(directory)
    }

    pub fn open(directory: &Path) -> Result<Self> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(Error::Corrupt("non-UTF-8 side record filename".into()));
            };
            if name.starts_with(".part-") {
                continue;
            }
            let seq = parse_name(name)?;
            if !entry.file_type()?.is_file() || files.insert(seq, entry.path()).is_some() {
                return Err(Error::Corrupt(format!("invalid side entry {name}")));
            }
        }
        let mut result = Self {
            directory: directory.to_path_buf(),
            points: BTreeMap::new(),
            reads: Cell::new(0),
        };
        for (seq, path) in files {
            let record = read_record(&path)?;
            if record.seq() != seq {
                return Err(Error::Corrupt(
                    "side record filename disagrees with its sequence".into(),
                ));
            }
            if record.seq() != result.head_seq() + 1 {
                return Err(Error::Corrupt(format!(
                    "side log has a gap before sequence {seq}"
                )));
            }
            if record.previous() != result.head_chain() || record.calculate_chain() != record.chain()
            {
                return Err(Error::Corrupt(format!(
                    "side record chain mismatch at sequence {seq}"
                )));
            }
            result.points.insert(seq, record.chain());
        }
        Ok(result)
    }

    pub fn head(&self) -> SidePoint {
        SidePoint {
            seq: self.head_seq(),
            chain: self.head_chain(),
        }
    }

    fn head_seq(&self) -> u64 {
        self.points.last_key_value().map_or(0, |(&seq, _)| seq)
    }

    fn head_chain(&self) -> crate::codec::Digest {
        self.points
            .last_key_value()
            .map_or(crate::codec::Digest::default(), |(_, chain)| *chain)
    }

    pub fn verify(&self, point: &SidePoint) -> Result<()> {
        if point.seq == 0 {
            if point.chain != crate::codec::Digest::default() {
                return Err(Error::Conflict("side origin must use the zero chain".into()));
            }
            return Ok(());
        }
        match self.points.get(&point.seq) {
            Some(chain) if *chain == point.chain => Ok(()),
            Some(_) => Err(Error::Conflict(format!(
                "side chain disagrees at sequence {}",
                point.seq
            ))),
            None => Err(Error::Scope(format!(
                "side sequence {} is outside retained range 0..={}",
                point.seq,
                self.head_seq()
            ))),
        }
    }

    pub fn read(&self, seq: u64) -> Result<SideRecord> {
        let expected = self.points.get(&seq).ok_or_else(|| {
            Error::Scope(format!(
                "no retained side record at {seq}; head {}",
                self.head_seq()
            ))
        })?;
        let path = self.directory.join(record_name(seq));
        self.reads.set(self.reads.get().saturating_add(1));
        let record = read_record(&path)?;
        if &record.chain() != expected {
            return Err(Error::Corrupt("stored side identity changed".into()));
        }
        Ok(record)
    }

    pub fn read_count(&self) -> u64 {
        self.reads.get()
    }

    pub fn append(&mut self, record: &SideRecord) -> Result<()> {
        let expected_seq = self
            .head_seq()
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("side sequence space exhausted".into()))?;
        if record.seq() != expected_seq {
            return Err(Error::Conflict(format!(
                "side record must continue at sequence {expected_seq}"
            )));
        }
        if record.previous() != self.head_chain() || record.calculate_chain() != record.chain() {
            return Err(Error::Corrupt("side record does not extend the chain".into()));
        }
        let data = record.encode();
        if SideRecord::decode(&data)? != *record {
            return Err(Error::Invalid("side record cannot round trip".into()));
        }
        disk::publish(&self.directory.join(record_name(expected_seq)), &data)?;
        self.points.insert(expected_seq, record.chain());
        Ok(())
    }

    pub fn between(&self, after: &SidePoint, credit: usize) -> Result<Vec<SideRecord>> {
        self.verify(after)?;
        if !(1..=MAX_SIDE_WINDOW).contains(&credit) {
            return Err(Error::Invalid(format!(
                "side window must have 1..={MAX_SIDE_WINDOW} entries"
            )));
        }
        self.points
            .range((
                std::ops::Bound::Excluded(after.seq),
                std::ops::Bound::Included(self.head_seq()),
            ))
            .take(credit)
            .map(|(&seq, _)| self.read(seq))
            .collect()
    }

    /// Every retained record in sequence order, used for seed packaging and
    /// promotion handoff.
    pub fn all_records(&self) -> Result<Vec<SideRecord>> {
        (1..=self.head_seq())
            .map(|seq| self.read(seq))
            .collect()
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

/// In-memory transaction registry reconstructed from a side log. It is the
/// authority on which identities are open, resolved, and what write-set each
/// identity owns.
#[derive(Debug, Clone)]
pub struct Registry {
    entries: BTreeMap<TxnId, RegistryEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryEntry {
    pub prepare: Prepare,
    pub decision: Option<Decision>,
}

impl RegistryEntry {
    pub fn is_open(&self) -> bool {
        self.decision.is_none()
    }
}

impl Registry {
    pub fn empty() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Replay a complete side log into a registry and verify every decision
    /// references its prepare with the same write-set identity.
    pub fn replay(records: &[SideRecord]) -> Result<Self> {
        let mut registry = Self::empty();
        for record in records {
            registry.observe(record)?;
        }
        Ok(registry)
    }

    pub fn observe(&mut self, record: &SideRecord) -> Result<()> {
        match record {
            SideRecord::Prepare(prepare) => {
                if self.entries.contains_key(&prepare.txid) {
                    return Err(Error::Corrupt(format!(
                        "transaction {} was prepared twice",
                        prepare.txid
                    )));
                }
                self.entries.insert(
                    prepare.txid.clone(),
                    RegistryEntry {
                        prepare: prepare.clone(),
                        decision: None,
                    },
                );
            }
            SideRecord::Decision(decision) => {
                let entry = self.entries.get_mut(&decision.txid).ok_or_else(|| {
                    Error::Corrupt(format!(
                        "decision for unknown transaction {}",
                        decision.txid
                    ))
                })?;
                if entry.decision.is_some() {
                    return Err(Error::Corrupt(format!(
                        "transaction {} received a second terminal decision",
                        decision.txid
                    )));
                }
                if decision.prepare_digest != entry.prepare.digest
                    || decision.timeline != entry.prepare.timeline
                {
                    return Err(Error::Corrupt(format!(
                        "decision does not match the prepared write-set of {}",
                        decision.txid
                    )));
                }
                entry.decision = Some(decision.clone());
            }
        }
        Ok(())
    }

    pub fn get(&self, txid: &TxnId) -> Option<&RegistryEntry> {
        self.entries.get(txid)
    }

    pub fn all(&self) -> impl Iterator<Item = &RegistryEntry> {
        self.entries.values()
    }

    pub fn open(&self) -> impl Iterator<Item = &RegistryEntry> {
        self.entries.values().filter(|entry| entry.is_open())
    }

    pub fn open_count(&self) -> usize {
        self.entries.values().filter(|entry| entry.is_open()).count()
    }

    /// An open prepare must carry its full write-set for this node to be able
    /// to decide it. A shell record (or a payload whose operations were lost)
    /// makes the registry incomplete and blocks handoff.
    pub fn require_complete(&self) -> Result<()> {
        for entry in self.entries.values().filter(|entry| entry.is_open()) {
            if entry.prepare.shell || entry.prepare.operations.is_empty() {
                return Err(Error::Corrupt(format!(
                    "prepared transaction {} is missing its write-set",
                    entry.prepare.txid
                )));
            }
        }
        Ok(())
    }

    /// Look up an existing prepare for an idempotent retry, rejecting a
    /// conflicting write-set or different timeline on the same identity.
    pub fn check_retry(
        &self,
        txid: &TxnId,
        timeline: &TimelineId,
        digest: PrepareDigest,
    ) -> Result<&Prepare> {
        let entry = self
            .entries
            .get(txid)
            .ok_or_else(|| Error::Conflict(format!("unknown prepared transaction {txid}")))?;
        if entry.prepare.timeline != *timeline || entry.prepare.digest != digest {
            return Err(Error::Conflict(format!(
                "transaction identity {txid} is already bound to another write-set"
            )));
        }
        Ok(&entry.prepare)
    }
}

/// Validate that commit decisions landing on this node's timeline only
/// reference WAL batches that exist at the expected point. Decisions committed
/// on a forked timeline are checked by that node instead.
pub fn verify_commit_batches(
    registry: &Registry,
    timeline: &TimelineId,
    verify_point: impl Fn(&Point) -> Result<()>,
) -> Result<()> {
    for entry in registry.entries.values() {
        if let Some(decision) = &entry.decision
            && decision.kind == DecisionKind::Commit
        {
            let point = decision.committed_point()?;
            if point.timeline == *timeline {
                verify_point(&point)?;
            }
        }
    }
    Ok(())
}
