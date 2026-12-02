use crate::{
    Error, Result,
    codec::{self, Digest, Lines},
    model::{Point, TimelineId},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lineage {
    pub timeline: TimelineId,
    pub parent: Option<Point>,
}

impl Lineage {
    pub fn root(timeline: TimelineId) -> Self {
        Self {
            timeline,
            parent: None,
        }
    }

    pub fn fork(timeline: TimelineId, anchor: Point) -> Result<Self> {
        if timeline == anchor.timeline {
            return Err(Error::Invalid(
                "a child timeline must have a new identity".into(),
            ));
        }
        Ok(Self {
            timeline,
            parent: Some(anchor),
        })
    }

    pub fn base(&self) -> Point {
        match &self.parent {
            Some(parent) => Point {
                timeline: self.timeline.clone(),
                lsn: parent.lsn,
                chain: codec::digest(
                    format!(
                        "RW-FORK-v1\n{}\n{}\n",
                        self.timeline,
                        codec::point_fields(parent)
                    )
                    .as_bytes(),
                ),
            },
            None => Point::origin(self.timeline.clone()),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let parent = self.parent.as_ref().map_or("-".into(), codec::point_fields);
        codec::seal(&format!("RW-TIMELINE-v1\n{}\n{parent}\n", self.timeline))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-TIMELINE-v1")?;
        let timeline = TimelineId::new(lines.take()?)?;
        let parent = lines.take()?;
        let result = if parent == "-" {
            Self::root(timeline)
        } else {
            Self::fork(timeline, codec::tuple_point(codec::fields(parent)?)?)?
        };
        lines.finish()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FollowerId(String);

impl FollowerId {
    pub fn new(value: &str) -> Result<Self> {
        let _: TimelineId = TimelineId::new(value)?;
        Ok(Self(value.to_string()))
    }
}

impl std::fmt::Display for FollowerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handoff {
    pub anchor: Point,
    pub follower: FollowerId,
    pub child: TimelineId,
}

impl Handoff {
    pub fn new(anchor: Point, follower: FollowerId, child: TimelineId) -> Result<Self> {
        Lineage::fork(child.clone(), anchor.clone())?;
        Ok(Self {
            anchor,
            follower,
            child,
        })
    }

    pub fn lineage(&self) -> Result<Lineage> {
        Lineage::fork(self.child.clone(), self.anchor.clone())
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-HANDOFF-v1\n{}\n{}\n{}\n",
            codec::point_fields(&self.anchor),
            self.follower,
            self.child
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-HANDOFF-v1")?;
        let anchor = codec::tuple_point(lines.row()?)?;
        let follower = FollowerId::new(lines.take()?)?;
        let child = TimelineId::new(lines.take()?)?;
        lines.finish()?;
        Self::new(anchor, follower, child)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    Standby,
    Primary(Handoff),
}

impl Role {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Standby => codec::seal("RW-ROLE-v1\nstandby\n"),
            Self::Primary(handoff) => codec::seal(&format!(
                "RW-ROLE-v1\nprimary\t{}\n",
                codec::hex(&handoff.encode())
            )),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-ROLE-v1")?;
        let line = lines.take()?;
        let role = if line == "standby" {
            Self::Standby
        } else {
            let [label, record] = codec::fields(line)?;
            if label != "primary" {
                return Err(Error::Corrupt("invalid node role".into()));
            }
            Self::Primary(Handoff::decode(&codec::unhex(record)?)?)
        };
        lines.finish()?;
        Ok(role)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwitchPhase {
    Intent,
    Committed,
}

impl SwitchPhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Intent => "intent",
            Self::Committed => "committed",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "intent" => Ok(Self::Intent),
            "committed" => Ok(Self::Committed),
            _ => Err(Error::Corrupt(format!("invalid switch phase {value:?}"))),
        }
    }
}

/// Durable record of a standby's in-place retarget from the fenced parent
/// line to the promoted child line. The phase transition is published with an
/// atomic metadata rename: an `intent` record leaves the complete old follow
/// state active, while a `committed` record selects the complete new base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwitchRecord {
    pub grant: Handoff,
    pub phase: SwitchPhase,
    pub rows: u64,
    pub row_digest: Digest,
}

impl SwitchRecord {
    pub fn new(grant: Handoff, phase: SwitchPhase, rows: u64, row_digest: Digest) -> Self {
        Self {
            grant,
            phase,
            rows,
            row_digest,
        }
    }

    pub fn lineage(&self) -> Result<Lineage> {
        self.grant.lineage()
    }

    pub fn base_point(&self) -> Result<Point> {
        Ok(self.grant.lineage()?.base())
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-SWITCH-v1\n{}\n{}\n{}\n{}\n",
            self.phase.as_str(),
            codec::hex(&self.grant.encode()),
            self.rows,
            self.row_digest,
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-SWITCH-v1")?;
        let phase = SwitchPhase::parse(lines.take()?)?;
        let grant = Handoff::decode(&codec::unhex(lines.take()?)?)?;
        let rows = codec::number(lines.take()?, "switch row count")?;
        let row_digest = codec::parse_digest(lines.take()?)?;
        lines.finish()?;
        Ok(Self {
            grant,
            phase,
            rows,
            row_digest,
        })
    }
}
