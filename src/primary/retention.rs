use crate::{
    Error, Result,
    codec::{self, Lines},
    model::Point,
};
use std::collections::BTreeSet;

/// The durable promise a source makes about how much history it keeps.
///
/// The record names the oldest point a managed follower may still use as an
/// incremental cursor, plus the managed follower set itself. Both live in the
/// same checksummed record so a restarted source still knows which followers
/// must report before it may reclaim further. A listed follower with no receipt
/// counts as the current floor, so it never pushes reclamation backwards; a
/// cursor strictly below the floor is asked to re-bootstrap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retention {
    pub floor: Point,
    pub followers: BTreeSet<crate::timeline::FollowerId>,
}

impl Retention {
    pub fn new(
        floor: Point,
        followers: impl IntoIterator<Item = crate::timeline::FollowerId>,
    ) -> Self {
        Self {
            floor,
            followers: followers.into_iter().collect(),
        }
    }

    pub fn contains(&self, follower: &crate::timeline::FollowerId) -> bool {
        self.followers.contains(follower)
    }

    pub fn encode(&self) -> Vec<u8> {
        let followers = self
            .followers
            .iter()
            .map(|follower| format!("follower\t{follower}\n"))
            .collect::<String>();
        codec::seal(&format!(
            "RW-RETENTION-v1\n{}\n{followers}",
            codec::point_fields(&self.floor)
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-RETENTION-v1")?;
        let floor = codec::tuple_point(lines.row()?)?;
        let mut followers = BTreeSet::new();
        while let Some(line) = lines.next_optional() {
            let [label, follower] = codec::fields(line)?;
            if label != "follower" {
                return Err(Error::Corrupt("invalid retention field".into()));
            }
            followers.insert(crate::timeline::FollowerId::new(follower)?);
        }
        Ok(Self { floor, followers })
    }
}
