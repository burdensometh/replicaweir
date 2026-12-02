pub mod inspect;
pub mod primary;
pub mod seed;
pub mod standby;
pub mod timeline;
pub mod transport;
pub mod wait;

pub mod codec;
pub mod disk;
pub mod fault;
pub mod model;

use std::{fmt, io};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Corrupt(String),
    Conflict(String),
    Scope(String),
    Remote {
        code: String,
        message: String,
    },
    Fault(fault::Stage),
    WaitTimeout {
        requested: model::Point,
        applied: model::Point,
        timeout_ms: u64,
    },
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
            Self::WaitTimeout { .. } => "wait-timeout",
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
            Self::WaitTimeout {
                requested,
                applied,
                timeout_ms,
            } => write!(
                f,
                "read-wait deadline after {timeout_ms} ms exceeded: requested point {requested} \
                 has not been applied; current applied point {applied}"
            ),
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
