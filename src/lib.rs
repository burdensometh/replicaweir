pub mod inspect;
pub mod primary;
pub mod seed;
pub mod standby;
pub mod timeline;
pub mod transport;

pub mod codec;
pub mod disk;
pub mod fault;
pub mod model;

/// Durable quorum commits: idempotent request tickets, distinct-follower
/// acknowledgement counting and queryable satisfaction state.
pub mod durable {
    pub use crate::primary::commit::{
        AckMode, CommitBook, CommitOutcome, CommitRequirement, CommitState, CommitStatus,
        DurableCommit, MAX_REQUIRED_ACKS, RequestId, decode_status_list, encode_status_list,
        operations_digest,
    };
}

pub use primary::commit::{
    AckMode as DurableAckMode, CommitOutcome as DurableCommitOutcome,
    CommitStatus as DurableCommitStatus, DurableCommit as DurableCommitRequest,
    RequestId as CommitRequestId,
};

use std::{fmt, io};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Corrupt(String),
    Conflict(String),
    Scope(String),
    Remote { code: String, message: String },
    Fault(fault::Stage),
}

impl Error {
    pub fn code(&self) -> &str {
        match self {
            Self::Io(_) => "io",
            Self::Invalid(_) => "invalid",
            Self::Corrupt(_) => "corrupt",
            Self::Conflict(_) => "conflict",
            Self::Scope(_) => "scope",
            Self::Remote { code, .. } => code,
            Self::Fault(_) => "fault",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Invalid(message)
            | Self::Corrupt(message)
            | Self::Conflict(message)
            | Self::Scope(message)
            | Self::Remote { message, .. } => f.write_str(message),
            Self::Fault(stage) => write!(f, "interrupted at {stage}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
