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
    txn::{Decision, Prepare, SidePoint, SideRecord, TxnId},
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
        let mut stream = self.start("seed", &format!("{chunk_rows}\n"))?;
        let reply = wire::reply(&mut stream)?;
        if reply.kind != "seed" || reply.parts == 0 {
            return Err(Error::Corrupt("missing seed reply".into()));
        }
        let manifest =
            seed::Manifest::decode(&wire::receive(&mut stream, seed::MAX_MANIFEST_BYTES)?)?;
        if reply.parts != manifest.chunks.len() + 1 + manifest.transactions.len() {
            return Err(Error::Corrupt("wrong seed reply length".into()));
        }
        let chunks = manifest
            .chunks
            .iter()
            .map(|info| wire::receive(&mut stream, info.bytes))
            .collect::<Result<Vec<_>>>()?;
        let side = manifest
            .transactions
            .iter()
            .map(|info| {
                let bytes = wire::receive(&mut stream, info.bytes)?;
                SideRecord::decode(&bytes)
            })
            .collect::<Result<Vec<_>>>()?;
        seed::store_with_side(destination, &manifest, &chunks, &side)?;
        Ok(manifest)
    }

    pub fn prepare(self, txid: &TxnId, operations: &[Mutation]) -> Result<Prepare> {
        crate::model::validate_batch(operations)?;
        let details = format!(
            "{txid}\n{}\n{}",
            operations.len(),
            operations
                .iter()
                .map(Mutation::encode)
                .collect::<String>()
        );
        let prepare = types::decode_prepare(&self.request("prepare", &details, "prepare", 4_194_304)?)?;
        if &prepare.txid != txid || prepare.operations != operations {
            return Err(Error::Corrupt(
                "prepare reply does not describe the submitted transaction".into(),
            ));
        }
        Ok(prepare)
    }

    pub fn commit_txn(
        self,
        txid: &TxnId,
        digest: Option<codec::Digest>,
    ) -> Result<Decision> {
        self.decision("commit-txn", txid, digest)
    }

    pub fn abort_txn(
        self,
        txid: &TxnId,
        digest: Option<codec::Digest>,
    ) -> Result<Decision> {
        self.decision("abort-txn", txid, digest)
    }

    fn decision(
        self,
        command: &str,
        txid: &TxnId,
        digest: Option<codec::Digest>,
    ) -> Result<Decision> {
        let digest = digest.map_or("-".to_string(), |digest| digest.to_string());
        let decision = types::decode_decision(
            &self.request(command, &format!("{txid}\n{digest}\n"), "decision", 4_194_304)?,
        )?;
        if &decision.txid != txid {
            return Err(Error::Corrupt(
                "decision reply names another transaction".into(),
            ));
        }
        Ok(decision)
    }

    pub fn txn_status(self, txid: &TxnId) -> Result<(Prepare, Option<Decision>)> {
        let bytes = self.request(
            "txn-status",
            &format!("{txid}\n"),
            "txn",
            4_194_304,
        )?;
        let (returned, prepare, decision) = types::decode_txn(&bytes)?;
        if &returned != txid {
            return Err(Error::Corrupt(
                "transaction status reply names another identity".into(),
            ));
        }
        Ok((prepare, decision))
    }

    /// Pull transaction side records newer than `after` from a primary.
    pub fn side_window(self, after: &SidePoint) -> Result<(SidePoint, Vec<SideRecord>)> {
        let mut stream = self.start("side-window", &format!("{}\n", after.encode_fields()))?;
        let reply = wire::reply(&mut stream)?;
        if reply.kind != "side-window" {
            return Err(Error::Corrupt("expected a side-window reply".into()));
        }
        let (head, entries) =
            types::decode_side_window(&wire::receive(&mut stream, 1024)?)?;
        if entries + 1 != reply.parts {
            return Err(Error::Corrupt("wrong side-window reply length".into()));
        }
        let mut records = Vec::with_capacity(entries);
        for _ in 0..entries {
            records.push(SideRecord::decode(&wire::receive(
                &mut stream,
                4_194_304,
            )?)?);
        }
        Ok((head, records))
    }

    /// Push transaction side records into a standby.
    pub fn deliver_side(self, records: &[SideRecord]) -> Result<(usize, SidePoint)> {
        if records.is_empty() || records.len() > crate::txn::MAX_SIDE_WINDOW {
            return Err(Error::Invalid("side delivery window is out of range".into()));
        }
        let details = format!(
            "{}\n{}\n",
            records.len(),
            records
                .iter()
                .map(|record| codec::hex(&record.encode()))
                .collect::<Vec<_>>()
                .join("\n")
        );
        let bytes = self.request("side-deliver", &details, "side-ack", 1024)?;
        types::decode_side_ack(&bytes)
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
