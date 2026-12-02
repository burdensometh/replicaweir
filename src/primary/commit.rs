//! Durable quorum commits with idempotent request handling and queryable state.
//!
//! A durable commit is a normal primary batch (appended to the WAL before the
//! request record is published) plus a persisted [`CommitRequirement`] that
//! names the exact committed point, the number of distinct managed followers
//! that must acknowledge it, and the acknowledgement frontier that counts
//! (`durable` receipt or `applied` readability).
//!
//! Satisfaction is always derived from the cumulative [`crate::primary::ack::AckBook`]
//! keyed by [`FollowerId`], so one follower with several connections or repeated
//! receipts contributes exactly one confirmation. Requirements survive a primary
//! restart because they are checksummed v1 records under `commits/`.

use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    model::{Batch, Mutation, Point},
    timeline::FollowerId,
};
use std::{
    collections::BTreeMap,
    fmt, fs,
    path::{Path, PathBuf},
};

/// Maximum number of distinct confirmations a single requirement may demand.
pub const MAX_REQUIRED_ACKS: usize = 1024;

/// Client-chosen idempotency key for a commit request. The same id always
/// resolves to the same committed write set; a retry never appends another
/// batch.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RequestId(String);

impl RequestId {
    pub fn new(value: impl AsRef<str>) -> Result<Self> {
        let value = value.as_ref();
        if value.is_empty()
            || value.len() > crate::model::MAX_ID
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(Error::Invalid(format!(
                "invalid commit request id {value:?}"
            )));
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for RequestId {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self> {
        Self::new(value)
    }
}

/// Which replica frontier satisfies a commit requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AckMode {
    /// The replica has durably received the batch in its inbox. It need not
    /// have applied it yet.
    Durable,
    /// The replica has applied the batch and serves it at its real readable
    /// point.
    Applied,
}

impl AckMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Applied => "applied",
        }
    }

    pub fn parse(text: &str) -> Result<Self> {
        match text {
            "durable" | "durability" | "dur" | "persistent" | "received" | "receive" => {
                Ok(Self::Durable)
            }
            "applied" | "apply" | "readable" => Ok(Self::Applied),
            _ => Err(Error::Invalid(format!(
                "unknown acknowledgement mode {text:?}; expected durable or applied"
            ))),
        }
    }
}

impl fmt::Display for AckMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Derived satisfaction state of a commit requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CommitState {
    /// At least `required` distinct followers report a qualifying frontier.
    Satisfied,
    /// The local batch is committed but the quorum is not yet complete.
    Pending,
}

impl CommitState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Satisfied => "satisfied",
            Self::Pending => "pending",
        }
    }

    fn parse(text: &str) -> Result<Self> {
        match text {
            "satisfied" | "complete" | "met" => Ok(Self::Satisfied),
            "pending" | "unsatisfied" | "unmet" | "waiting" => Ok(Self::Pending),
            _ => Err(Error::Corrupt(format!("invalid commit state {text:?}"))),
        }
    }
}

impl fmt::Display for CommitState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The persisted requirement attached to one committed batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRequirement {
    pub request: RequestId,
    pub point: Point,
    pub required: usize,
    pub mode: AckMode,
    pub created_ms: u64,
    /// FNV-1a digest of the canonical write set, used to reject a retried id
    /// that carries a different mutation set.
    pub ops_digest: codec::Digest,
}

impl CommitRequirement {
    pub fn file_name(&self) -> String {
        format!("{}.commit", self.request)
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-COMMIT-v1\n{}\n{}\n{}\t{}\t{}\n{}\n",
            self.request,
            codec::point_fields(&self.point),
            self.required,
            self.mode.as_str(),
            self.created_ms,
            self.ops_digest,
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-COMMIT-v1")?;
        let request = RequestId::new(lines.take()?)?;
        let point = codec::tuple_point(lines.row()?)?;
        let [required, mode, created_ms] = lines.row()?;
        let ops_digest = codec::parse_digest(lines.take()?)?;
        lines.finish()?;
        let required = codec::number::<usize>(required, "required acknowledgements")?;
        if !(1..=MAX_REQUIRED_ACKS).contains(&required) {
            return Err(Error::Corrupt(format!(
                "commit requirement {request} has invalid quorum {required}"
            )));
        }
        Ok(Self {
            request,
            point,
            required,
            mode: AckMode::parse(mode).map_err(|_| Error::Corrupt("invalid commit mode".into()))?,
            created_ms: codec::number(created_ms, "commit clock")?,
            ops_digest,
        })
    }
}

/// The queryable state of one commit request, recomputed from the ACK book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitStatus {
    pub request: RequestId,
    pub point: Point,
    pub required: usize,
    pub mode: AckMode,
    pub state: CommitState,
    pub confirmed: usize,
    /// Distinct follower ids whose cumulative receipt qualifies, sorted.
    pub followers: Vec<FollowerId>,
}

impl CommitStatus {
    pub fn satisfied(&self) -> bool {
        self.state == CommitState::Satisfied
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-COMMIT-STATUS-v1\n{}\n{}\n{}\t{}\t{}\t{}\n{}\n",
            self.request,
            codec::point_fields(&self.point),
            self.required,
            self.mode.as_str(),
            self.confirmed,
            self.state.as_str(),
            followers_csv(&self.followers),
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-COMMIT-STATUS-v1")?;
        let request = RequestId::new(lines.take()?)?;
        let point = codec::tuple_point(lines.row()?)?;
        let [required, mode, confirmed, state] = lines.row()?;
        let followers = parse_followers(lines.take()?)?;
        lines.finish()?;
        let required = codec::number::<usize>(required, "required acknowledgements")?;
        let confirmed = codec::number::<usize>(confirmed, "confirmed acknowledgements")?;
        if confirmed > followers.len() {
            return Err(Error::Corrupt(
                "commit status count disagrees with followers".into(),
            ));
        }
        Ok(Self {
            request,
            point,
            required,
            mode: AckMode::parse(mode).map_err(|_| Error::Corrupt("invalid commit mode".into()))?,
            state: CommitState::parse(state)?,
            confirmed,
            followers,
        })
    }

    /// Encode the reply header for a `commit-durable` RPC; `replayed` marks a
    /// duplicate request that was served from the persisted idempotency record.
    pub fn encode_result(&self, replayed: bool) -> Vec<u8> {
        codec::seal(&format!(
            "RW-COMMIT-RESULT-v1\n{}\n{}\n{}\t{}\t{}\t{}\t{}\n{}\n",
            self.request,
            codec::point_fields(&self.point),
            self.required,
            self.mode.as_str(),
            self.confirmed,
            self.state.as_str(),
            u8::from(replayed),
            followers_csv(&self.followers),
        ))
    }

    pub fn decode_result(bytes: &[u8]) -> Result<(Self, bool)> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-COMMIT-RESULT-v1")?;
        let request = RequestId::new(lines.take()?)?;
        let point = codec::tuple_point(lines.row()?)?;
        let [required, mode, confirmed, state, replayed] = lines.row()?;
        let followers = parse_followers(lines.take()?)?;
        lines.finish()?;
        let required = codec::number::<usize>(required, "required acknowledgements")?;
        let confirmed = codec::number::<usize>(confirmed, "confirmed acknowledgements")?;
        let replayed = match replayed {
            "0" => false,
            "1" => true,
            _ => return Err(Error::Corrupt("invalid replayed flag".into())),
        };
        let status = Self {
            request,
            point,
            required,
            mode: AckMode::parse(mode).map_err(|_| Error::Corrupt("invalid commit mode".into()))?,
            state: CommitState::parse(state)?,
            confirmed,
            followers,
        };
        Ok((status, replayed))
    }
}

/// The result of a durable commit call: the original batch plus the current
/// quorum state. A replayed call returns the exact original batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    pub batch: Batch,
    pub status: CommitStatus,
    pub replayed: bool,
}

/// Parameters for a durable commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableCommit {
    pub id: RequestId,
    pub required: usize,
    pub mode: AckMode,
    pub operations: Vec<Mutation>,
    pub committed_ms: Option<u64>,
}

impl DurableCommit {
    pub fn new(
        id: impl AsRef<str>,
        required: usize,
        mode: AckMode,
        operations: Vec<Mutation>,
    ) -> Result<Self> {
        let request = Self {
            id: RequestId::new(id)?,
            required,
            mode,
            operations,
            committed_ms: None,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn at(mut self, committed_ms: u64) -> Self {
        self.committed_ms = Some(committed_ms);
        self
    }

    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_REQUIRED_ACKS).contains(&self.required) {
            return Err(Error::Invalid(format!(
                "required acknowledgements must be in 1..={MAX_REQUIRED_ACKS}"
            )));
        }
        crate::model::validate_batch(&self.operations)
    }
}

/// Digest of the canonical write set for idempotency conflict detection.
pub fn operations_digest(operations: &[Mutation]) -> codec::Digest {
    let mut hash = codec::digest(b"RW-COMMIT-OPS-v1\n");
    for operation in operations {
        hash = codec::extend(hash, operation.encode().as_bytes());
    }
    hash
}

pub fn encode_status_list(statuses: &[CommitStatus]) -> Vec<u8> {
    let mut body = format!("RW-COMMIT-LIST-v1\n{}\n", statuses.len());
    for status in statuses {
        body.push_str(&codec::hex(&status.encode()));
        body.push('\n');
    }
    codec::seal(&body)
}

pub fn decode_status_list(bytes: &[u8]) -> Result<Vec<CommitStatus>> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-COMMIT-LIST-v1")?;
    let count = codec::number::<usize>(lines.take()?, "commit list count")?;
    let mut statuses = Vec::with_capacity(count);
    for _ in 0..count {
        let record = codec::unhex(lines.take()?)?;
        statuses.push(CommitStatus::decode(&record)?);
    }
    lines.finish()?;
    Ok(statuses)
}

fn followers_csv(followers: &[FollowerId]) -> String {
    if followers.is_empty() {
        "-".to_string()
    } else {
        followers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn parse_followers(value: &str) -> Result<Vec<FollowerId>> {
    if value == "-" || value.is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(FollowerId::new)
        .collect::<Result<Vec<_>>>()
}

/// Durable store of commit requirements under `commits/<request-id>.commit`.
pub struct CommitBook {
    directory: PathBuf,
    records: BTreeMap<RequestId, CommitRequirement>,
}

impl CommitBook {
    pub fn create(directory: &Path) -> Result<()> {
        disk::make_dir(directory)
    }

    pub fn open(directory: &Path, verify: impl Fn(&Point) -> Result<()>) -> Result<Self> {
        let mut result = Self {
            directory: directory.to_path_buf(),
            records: BTreeMap::new(),
        };
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(result),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy().into_owned();
            if name.starts_with(".part-") {
                continue;
            }
            let record = CommitRequirement::decode(&disk::read(&entry.path(), 4096)?)?;
            if !entry.file_type()?.is_file() || name != record.file_name() {
                return Err(Error::Corrupt(
                    "commit request file has the wrong name".into(),
                ));
            }
            verify(&record.point)?;
            result.records.insert(record.request.clone(), record);
        }
        Ok(result)
    }

    pub fn get(&self, request: &RequestId) -> Option<&CommitRequirement> {
        self.records.get(request)
    }

    pub fn persist(&mut self, record: CommitRequirement) -> Result<()> {
        disk::publish(&self.directory.join(record.file_name()), &record.encode())?;
        self.records.insert(record.request.clone(), record);
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = &CommitRequirement> {
        self.records.values()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}
