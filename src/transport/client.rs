use super::{
    WindowConfig,
    types::{self, SyncReport},
    wire,
};
use crate::{
    Error, Result, codec,
    inspect::{Page, PageRequest, Query, ReadResult},
    model::{Batch, Lsn, MAX_BATCH_BYTES, Mutation, Point, TimelineId},
    primary::{PrimaryStatus, ack::Ack},
    seed,
    standby::Progress,
    timeline::{FollowerId, Handoff},
};
use std::{
    net::{SocketAddr, TcpStream},
    path::Path,
};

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
        self.export_seed_at(destination, chunk_rows, None)
    }

    /// Exports a seed package fixed at a retained source point. With `at`
    /// set, the manifest, chunks and row digest all describe that exact
    /// commit point rather than the current source head.
    pub fn export_seed_at(
        self,
        destination: &Path,
        chunk_rows: usize,
        at: Option<(TimelineId, Lsn)>,
    ) -> Result<seed::Manifest> {
        let details = match &at {
            None => format!("{chunk_rows}\n"),
            Some((timeline, lsn)) => format!("{chunk_rows}\n{timeline}\t{lsn}\n"),
        };
        let mut stream = self.start("seed", &details)?;
        let reply = wire::reply(&mut stream)?;
        if reply.kind != "seed" || reply.parts == 0 {
            return Err(Error::Corrupt("missing seed reply".into()));
        }
        let manifest =
            seed::Manifest::decode(&wire::receive(&mut stream, seed::MAX_MANIFEST_BYTES)?)?;
        if let Some((timeline, lsn)) = &at
            && (&manifest.point.timeline, manifest.point.lsn) != (timeline, *lsn)
        {
            return Err(Error::Corrupt(
                "source exported a seed for a different point".into(),
            ));
        }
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
