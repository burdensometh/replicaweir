use crate::{Error, Result};
use std::{fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    BeforeSend,
    AfterReceive,
    AfterApply,
    BeforeAck,
    AfterAck,
    AfterIntent,
    AfterPrimary,
    AfterRole,
    AfterSwitchIntent,
    AfterSwitchBase,
    AfterSwitchCommit,
}

impl Stage {
    pub const ALL: [Self; 11] = [
        Self::BeforeSend,
        Self::AfterReceive,
        Self::AfterApply,
        Self::BeforeAck,
        Self::AfterAck,
        Self::AfterIntent,
        Self::AfterPrimary,
        Self::AfterRole,
        Self::AfterSwitchIntent,
        Self::AfterSwitchBase,
        Self::AfterSwitchCommit,
    ];
}

impl fmt::Display for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BeforeSend => "before-send",
            Self::AfterReceive => "after-receive",
            Self::AfterApply => "after-apply",
            Self::BeforeAck => "before-ack",
            Self::AfterAck => "after-ack",
            Self::AfterIntent => "after-intent",
            Self::AfterPrimary => "after-primary",
            Self::AfterRole => "after-role",
            Self::AfterSwitchIntent => "after-switch-intent",
            Self::AfterSwitchBase => "after-switch-base",
            Self::AfterSwitchCommit => "after-switch-commit",
        })
    }
}

impl FromStr for Stage {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|stage| stage.to_string() == value)
            .ok_or_else(|| Error::Invalid(format!("unknown fault stage {value:?}")))
    }
}

#[derive(Debug, Default)]
pub struct Fault {
    stage: Option<Stage>,
    hard_exit: bool,
}

impl Fault {
    pub fn returning(stage: Stage) -> Self {
        Self {
            stage: Some(stage),
            hard_exit: false,
        }
    }

    pub fn exiting(stage: Stage) -> Self {
        Self {
            stage: Some(stage),
            hard_exit: true,
        }
    }

    pub fn check(&mut self, stage: Stage) -> Result<()> {
        if self.stage == Some(stage) {
            self.stage = None;
            if self.hard_exit {
                eprintln!("fault: interrupted at {stage}");
                std::process::exit(75);
            }
            return Err(Error::Fault(stage));
        }
        Ok(())
    }
}
