use super::{
    WindowConfig,
    types::{self, SyncReport},
    wire,
};
use crate::{
    Error, Result, codec,
    inspect::{Page, PageRequest, Query, ReadResult},
    model::{Batch, Lsn, MAX_BATCH_BYTES, Mutation, Point},
    primary::{PrimaryStatus, ack::Ack},
    seed,
    standby::Progress,
    timeline::{FollowerId, Handoff},
    wait::WaitRead,
};
use std::{
    borrow::Borrow,
    net::{SocketAddr, TcpStream},
    path::Path,
    time::{Duration, Instant},
};

/// A wait deadline accepted by [`Client::read_wait`]: a relative
/// [`Duration`], a millisecond count as `u64`, or an absolute [`Instant`]
/// (interpreted as the remaining time until it).
pub trait WaitDeadline {
    fn into_wait_timeout(self) -> Duration;
}

impl WaitDeadline for Duration {
    fn into_wait_timeout(self) -> Duration {
        self
    }
}

impl WaitDeadline for u64 {
    fn into_wait_timeout(self) -> Duration {
        Duration::from_millis(self)
    }
}

impl WaitDeadline for Instant {
    fn into_wait_timeout(self) -> Duration {
        self.saturating_duration_since(Instant::now())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Client {
    address: SocketAddr,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Window {
    pub source: Point,
    pub batches: Vec<Batch>,
}

impl Client {
    pub fn new(address: SocketAddr) -> Result<Self> {
        Ok(Self {
            address: wire::require_loopback(address)?,
        })
    }

    fn start(self, command: &str, details: &str) -> Result<TcpStream> {
        let mut stream = wire::connect(self.address)?;
        wire::request(&mut stream, command, details)?;
        Ok(stream)
    }

    fn request(self, command: &str, details: &str, kind: &str, max: usize) -> Result<Vec<u8>> {
        wire::one(&mut self.start(command, details)?, kind, max)
    }

    pub fn primary_status(self) -> Result<PrimaryStatus> {
        types::decode_primary(&self.request("primary-status", "", "primary-status", 4096)?)
    }

    pub fn standby_status(self) -> Result<Progress> {
        types::decode_progress(&self.request("standby-status", "", "progress", 4096)?)
    }

    pub fn commit(self, operations: &[Mutation]) -> Result<Batch> {
        // Validate budgets before making a remote write.
        crate::model::validate_batch(operations)?;
        let batch = Batch::decode(&self.request(
            "commit",
            &types::encode_batch_operations(operations),
            "batch",
            MAX_BATCH_BYTES,
        )?)?;
        if batch.operations != operations {
            return Err(Error::Corrupt(
                "commit reply does not describe submitted operations".into(),
            ));
        }
        Ok(batch)
    }

    pub fn point(self, lsn: Lsn) -> Result<Point> {
        let point =
            types::decode_point(&self.request("point", &format!("{lsn}\n"), "point", 1024)?)?;
        if point.lsn != lsn {
            return Err(Error::Corrupt("source returned an unexpected point".into()));
        }
        Ok(point)
    }

    pub fn batch(self, lsn: Lsn) -> Result<Batch> {
        let batch = Batch::decode(&self.request(
            "batch",
            &format!("{lsn}\n"),
            "batch",
            MAX_BATCH_BYTES,
        )?)?;
        if batch.point.lsn != lsn {
            return Err(Error::Corrupt("source returned an unexpected batch".into()));
        }
        Ok(batch)
    }

    pub fn window(self, after: &Point, through: Lsn, credit: WindowConfig) -> Result<Window> {
        let credit = WindowConfig::new(credit.entries)?;
        let details = format!(
            "{}\n{through}\t{}\n",
            codec::point_fields(after),
            credit.entries
        );
        let mut stream = self.start("window", &details)?;
        let reply = wire::reply(&mut stream)?;
        if reply.kind != "window" || !(1..=credit.entries + 1).contains(&reply.parts) {
            return Err(Error::Corrupt("invalid window reply size".into()));
        }
        let (source, end, entries) = types::decode_window(&wire::receive(&mut stream, 1024)?)?;
        source.require_timeline(&after.timeline)?;
        if end != through || end > source.lsn || end < after.lsn || entries + 1 != reply.parts {
            return Err(Error::Corrupt("invalid window bounds".into()));
        }
        let needed = usize::try_from(end - after.lsn)
            .unwrap_or(usize::MAX)
            .min(credit.entries);
        if needed != entries {
            return Err(Error::Corrupt("window omitted contiguous entries".into()));
        }
        let mut batches = Vec::<Batch>::with_capacity(entries);
        for _ in 0..entries {
            let batch = Batch::decode(&wire::receive(&mut stream, MAX_BATCH_BYTES)?)?;
            batch.follows(batches.last().map_or(after, |prior| &prior.point))?;
            batches.push(batch);
        }
        if end == source.lsn
            && batches.last().map_or(after, |batch| &batch.point).lsn == end
            && batches.last().map_or(after, |batch| &batch.point) != &source
        {
            return Err(Error::Corrupt(
                "window final batch does not match source proof".into(),
            ));
        }
        Ok(Window { source, batches })
    }

    pub fn acknowledge(self, ack: &Ack) -> Result<Ack> {
        let returned = self.read_ack("ack", &format!("{}\n", codec::hex(&ack.encode())))?;
        if &returned != ack {
            return Err(Error::Corrupt("source returned a different ACK".into()));
        }
        Ok(returned)
    }

    pub fn ack_status(self, follower: &FollowerId) -> Result<Ack> {
        let returned = self.read_ack("ack-status", &format!("{follower}\n"))?;
        if &returned.follower != follower {
            return Err(Error::Corrupt(
                "source returned an ACK for another follower".into(),
            ));
        }
        Ok(returned)
    }

    fn read_ack(self, command: &str, details: &str) -> Result<Ack> {
        Ack::decode(&self.request(command, details, "ack", 2048)?)
    }

    pub fn export_seed(self, destination: &Path, chunk_rows: usize) -> Result<seed::Manifest> {
        let mut stream = self.start("seed", &format!("{chunk_rows}\n"))?;
        let reply = wire::reply(&mut stream)?;
        if reply.kind != "seed" || reply.parts == 0 {
            return Err(Error::Corrupt("missing seed reply".into()));
        }
        let manifest =
            seed::Manifest::decode(&wire::receive(&mut stream, seed::MAX_MANIFEST_BYTES)?)?;
        if reply.parts != manifest.chunks.len() + 1 {
            return Err(Error::Corrupt("wrong seed reply length".into()));
        }
        let chunks = manifest
            .chunks
            .iter()
            .map(|info| wire::receive(&mut stream, info.bytes))
            .collect::<Result<Vec<_>>>()?;
        seed::store(destination, &manifest, &chunks)?;
        Ok(manifest)
    }

    pub fn fence(self, grant: &Handoff) -> Result<Handoff> {
        let record = Handoff::decode(&self.request(
            "fence",
            &format!("{}\n", codec::hex(&grant.encode())),
            "handoff",
            2048,
        )?)?;
        if &record != grant {
            return Err(Error::Corrupt("source returned a different handoff".into()));
        }
        Ok(record)
    }

    pub fn handoff_status(self) -> Result<Handoff> {
        Handoff::decode(&self.request("handoff-status", "", "handoff", 2048)?)
    }

    pub fn read(self, query: &Query) -> Result<ReadResult> {
        let result = ReadResult::decode(&self.request(
            "read",
            &query.describe(),
            "read",
            codec::MAX_FRAME,
        )?)?;
        result.verify(query)?;
        Ok(result)
    }

    /// Read from a standby after waiting until its applied frontier reaches
    /// `minimum` on the same timeline.
    ///
    /// `deadline` may be a relative [`Duration`], a millisecond count (`u64`),
    /// or an absolute [`Instant`]. The server keeps waiting through durable
    /// but unapplied batches and returns the rows and point of the one
    /// snapshot that satisfied the floor. On deadline the server replies with
    /// `Error::Remote { code: "wait-timeout", .. }` whose text names both the
    /// requested and current applied points; a foreign timeline fails
    /// immediately with code `scope`.
    pub fn read_wait<P, D, Q>(self, minimum: P, deadline: D, query: Q) -> Result<ReadResult>
    where
        P: Borrow<Point>,
        D: WaitDeadline,
        Q: Borrow<Query>,
    {
        let minimum = minimum.borrow();
        let query = query.borrow();
        let timeout = deadline.into_wait_timeout();
        let wait = WaitRead::new(minimum.clone(), timeout, query.clone())?;
        let mut stream = wire::connect(self.address)?;
        // Let the server's authoritative deadline reply arrive before the
        // socket's own read timeout fires.
        stream.set_read_timeout(Some(timeout.saturating_add(Duration::from_secs(5))))?;
        stream.set_write_timeout(Some(Duration::from_secs(15)))?;
        wire::request(&mut stream, "read-wait", &wait.details())?;
        let reply = wire::reply(&mut stream)?;
        if reply.parts != 1 || !matches!(reply.kind.as_str(), "read-wait" | "read") {
            return Err(Error::Corrupt(format!(
                "expected one read-wait record, got reply kind {} with {} parts",
                reply.kind, reply.parts
            )));
        }
        let data = wire::receive(&mut stream, codec::MAX_FRAME)?;
        let result = ReadResult::decode(&data)?;
        result.verify(query)?;
        if query.at().is_none()
            && (result.point.timeline != minimum.timeline || result.point.lsn < minimum.lsn)
        {
            return Err(Error::Corrupt(format!(
                "read-wait snapshot {} does not reach requested floor {minimum}",
                result.point
            )));
        }
        Ok(result)
    }

    /// Alias for [`Client::read_wait`] with the arguments in the same order.
    pub fn wait_read<P, D, Q>(self, minimum: P, deadline: D, query: Q) -> Result<ReadResult>
    where
        P: Borrow<Point>,
        D: WaitDeadline,
        Q: Borrow<Query>,
    {
        self.read_wait(minimum, deadline, query)
    }

    /// Millisecond-count variant of [`Client::read_wait`].
    pub fn read_wait_ms<P, Q>(self, minimum: P, timeout_ms: u64, query: Q) -> Result<ReadResult>
    where
        P: Borrow<Point>,
        Q: Borrow<Query>,
    {
        self.read_wait(minimum, Duration::from_millis(timeout_ms), query)
    }

    /// Descriptive alias for [`Client::read_wait`] (read-after-write wait).
    pub fn read_after_write<P, D, Q>(self, minimum: P, deadline: D, query: Q) -> Result<ReadResult>
    where
        P: Borrow<Point>,
        D: WaitDeadline,
        Q: Borrow<Query>,
    {
        self.read_wait(minimum, deadline, query)
    }

    pub fn page(self, request: &PageRequest) -> Result<Page> {
        Page::decode(
            &self.request("page", &request.describe(), "page", codec::MAX_FRAME)?,
            request,
        )
    }

    pub fn sync_standby(
        self,
        upstream: SocketAddr,
        credit: WindowConfig,
        max_apply: usize,
    ) -> Result<SyncReport> {
        wire::require_loopback(upstream)?;
        let credit = WindowConfig::new(credit.entries)?;
        let report = SyncReport::decode(&self.request(
            "sync",
            &format!("{upstream}\t{}\t{max_apply}\n", credit.entries),
            "sync",
            10_240,
        )?)?;
        if report.received > credit.entries || report.applied > max_apply {
            return Err(Error::Corrupt(
                "sync activity exceeded its requested limits".into(),
            ));
        }
        Ok(report)
    }

    pub fn apply_standby(self, max_apply: usize) -> Result<Progress> {
        types::decode_progress(&self.request(
            "apply",
            &format!("{max_apply}\n"),
            "progress",
            4096,
        )?)
    }
}
