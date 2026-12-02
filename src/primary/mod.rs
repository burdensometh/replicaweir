pub mod ack;
pub mod journal;

use crate::{
    Error, Result, disk,
    model::{self, Batch, Lsn, Mutation, Point, Snapshot, TimelineId, TxnRef},
    seed,
    timeline::{FollowerId, Handoff, Lineage},
    txn::{
        Decision, DecisionKind, Prepare, PrepareDigest, Registry, RegistryEntry, SideLog,
        SidePoint, SideRecord, TxnId, verify_commit_batches, write_set_digest,
    },
};
use ack::{Ack, AckBook};
use journal::Journal;
use std::path::{Path, PathBuf};

const TXN_DIR: &str = "txn";

pub struct Primary {
    root: PathBuf,
    lineage: Lineage,
    log: Journal,
    side: SideLog,
    registry: Registry,
    current: Snapshot,
    acks: AckBook,
    fence: Option<Handoff>,
    _lock: disk::WriterLock,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrimaryStatus {
    pub head: Point,
    pub base: Point,
    pub lineage: Lineage,
    pub fenced: bool,
    pub side: SidePoint,
    pub open_prepares: usize,
}

impl Primary {
    pub fn create(root: &Path, timeline: TimelineId) -> Result<()> {
        let lineage = Lineage::root(timeline.clone());
        Self::initialize(root, &lineage, &Snapshot::empty(timeline))
    }

    pub(crate) fn initialize(root: &Path, lineage: &Lineage, snapshot: &Snapshot) -> Result<()> {
        if snapshot.point != lineage.base() {
            return Err(Error::Conflict(
                "primary base does not match timeline lineage".into(),
            ));
        }
        disk::stage_directory(root, |stage| {
            disk::publish(&stage.join("timeline.v1"), &lineage.encode())?;
            Journal::create(&stage.join("wal"))?;
            SideLog::create(&stage.join(TXN_DIR))?;
            AckBook::create(&stage.join("acks"))?;
            seed::write(&stage.join("base"), snapshot, seed::DEFAULT_CHUNK_ROWS)?;
            Ok(())
        })
    }

    pub fn open(root: &Path) -> Result<Self> {
        let lineage = read_lineage(root)?;
        if lineage.parent.is_some() {
            let parent = root
                .parent()
                .ok_or_else(|| Error::Conflict("child primary requires its node root".into()))?;
            let canonical = std::fs::canonicalize(root)?;
            if std::fs::canonicalize(crate::timeline::primary_path(parent)?)? != canonical {
                return Err(Error::Conflict(
                    "child primary is outside its published node root".into(),
                ));
            }
        }
        Self::open_prepared(root)
    }

    pub(crate) fn open_prepared(root: &Path) -> Result<Self> {
        let lock = disk::WriterLock::acquire(root)?;
        let lineage = read_lineage(root)?;
        let base = seed::load(&root.join("base"))?;
        if base.point != lineage.base() || (lineage.parent.is_none() && !base.rows.is_empty()) {
            return Err(Error::Corrupt("primary base does not match lineage".into()));
        }
        let mut log = Journal::open(&root.join("wal"), &base.point)?;
        let mut side = SideLog::open(&root.join(TXN_DIR))?;
        let records = side.all_records()?;
        let registry = Registry::replay(&records)?;
        Self::reconcile(&mut log, &mut side, &registry, &lineage)?;
        let current = log.replay(base, log.head().lsn)?;
        let acks = AckBook::open(&root.join("acks"), |point| log.verify(point))?;
        let fence = disk::read_optional(&root.join("fence.v1"), 2048)?
            .as_deref()
            .map(Handoff::decode)
            .transpose()?;
        if let Some(record) = &fence {
            if record.anchor != current.point {
                return Err(Error::Corrupt(
                    "fence does not name the durable source head".into(),
                ));
            }
            let report = acks
                .get(&record.follower)
                .ok_or_else(|| Error::Corrupt("fence has no follower receipt".into()))?;
            if report.applied != record.anchor || report.durable != record.anchor {
                return Err(Error::Corrupt(
                    "fence follower has an inconsistent receipt".into(),
                ));
            }
            if report.side != side.head() {
                return Err(Error::Corrupt(
                    "fence follower has not durably received the full transaction log".into(),
                ));
            }
        }
        Ok(Self {
            root: root.to_path_buf(),
            lineage,
            log,
            side,
            registry,
            current,
            acks,
            fence,
            _lock: lock,
        })
    }

    /// Reconcile the transaction side log with the WAL after a reopen. A
    /// decision can never be forgotten; if its commit batch did not reach the
    /// WAL before a crash, the decision is rolled forward here. Batches that
    /// carry a transaction reference must match the durable decision.
    fn reconcile(
        log: &mut Journal,
        side: &mut SideLog,
        registry: &Registry,
        lineage: &Lineage,
    ) -> Result<()> {
        registry.require_complete()?;
        let timeline = &lineage.timeline;
        for lsn in (log.base().lsn + 1)..=log.head().lsn {
            let batch = log.read(lsn)?;
            if let Some(reference) = &batch.transaction {
                let txid = TxnId::new(&reference.txid)?;
                let entry = registry.get(&txid).ok_or_else(|| {
                    Error::Corrupt(format!(
                        "WAL batch {lsn} commits transaction {txid} with no prepare record"
                    ))
                })?;
                let decision = entry.decision.as_ref().ok_or_else(|| {
                    Error::Corrupt(format!(
                        "WAL batch {lsn} commits unresolved transaction {txid}"
                    ))
                })?;
                if decision.kind != DecisionKind::Commit
                    || decision.prepare_digest != reference.digest
                    || decision.committed_point()? != batch.point
                {
                    return Err(Error::Corrupt(format!(
                        "WAL batch {lsn} disagrees with the decision for {txid}"
                    )));
                }
            }
        }
        for entry in registry.all() {
            if let Some(decision) = &entry.decision
                && decision.kind == DecisionKind::Commit
            {
                let point = decision.committed_point()?;
                if point.timeline != *timeline {
                    // A decision inherited across a fork belongs to another
                    // timeline; its batch was handed over inside the base image
                    // rather than this node's WAL.
                    continue;
                }
                if point.lsn > log.head().lsn {
                    // Crash window: the decision was durable but its batch was
                    // not. Rebuild the exact batch from its prepared write-set
                    // and roll it forward onto the same LSN.
                    let previous = if point.lsn == log.base().lsn + 1 {
                        log.base().clone()
                    } else {
                        log.point(point.lsn - 1)?.clone()
                    };
                    let batch = Batch::new_transaction(
                        &previous,
                        decision.commit_ms,
                        entry.prepare.operations.clone(),
                        Some(TxnRef {
                            txid: entry.prepare.txid.to_string(),
                            digest: entry.prepare.digest,
                        }),
                    )?;
                    if batch.point != point {
                        return Err(Error::Corrupt(
                            "roll-forward batch rebuilds a different point".into(),
                        ));
                    }
                    log.append(&batch)?;
                } else {
                    log.verify(&point)?;
                }
            }
        }
        verify_commit_batches(registry, timeline, |point| log.verify(point))?;
        let _ = side;
        Ok(())
    }

    pub fn status(&self) -> PrimaryStatus {
        PrimaryStatus {
            head: self.current.point.clone(),
            base: self.log.base().clone(),
            lineage: self.lineage.clone(),
            fenced: self.fence.is_some(),
            side: self.side.head(),
            open_prepares: self.registry.open_count(),
        }
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.current
    }

    pub fn commit(&mut self, operations: Vec<Mutation>) -> Result<Batch> {
        self.commit_at(model::epoch_ms(), operations)
    }

    pub fn commit_at(&mut self, time_ms: u64, operations: Vec<Mutation>) -> Result<Batch> {
        self.require_writable()?;
        let batch = Batch::new(&self.current.point, time_ms, operations)?;
        self.log.append(&batch)?;
        self.current.advance(&batch)?;
        Ok(batch)
    }

    fn require_writable(&self) -> Result<()> {
        if self.fence.is_some() {
            return Err(Error::Conflict(
                "source was permanently fenced by a handoff".into(),
            ));
        }
        Ok(())
    }

    // --- Prepared transactions ---------------------------------------------

    pub fn prepare(&mut self, txid: TxnId, operations: Vec<Mutation>) -> Result<Prepare> {
        self.prepare_at(model::epoch_ms(), txid, operations)
    }

    pub fn prepare_at(
        &mut self,
        _time_ms: u64,
        txid: TxnId,
        operations: Vec<Mutation>,
    ) -> Result<Prepare> {
        self.require_writable()?;
        model::validate_batch(&operations)?;
        let digest = write_set_digest(&self.current.point.timeline, &txid, &operations);
        if self.registry.get(&txid).is_some() {
            // Idempotent retry: the same identity must describe exactly the
            // same write-set. A conflicting payload cannot occupy the id.
            let existing = self
                .registry
                .check_retry(&txid, &self.current.point.timeline, digest)?;
            return Ok(existing.clone());
        }
        let prepare = Prepare::new(
            self.side.head().seq + 1,
            self.side.head().chain,
            txid,
            self.current.point.timeline.clone(),
            operations,
        )?;
        let record = SideRecord::Prepare(prepare.clone());
        self.side.append(&record)?;
        self.registry.observe(&record)?;
        Ok(prepare)
    }

    pub fn commit_prepared(
        &mut self,
        txid: &TxnId,
        digest: Option<PrepareDigest>,
    ) -> Result<Decision> {
        self.require_writable()?;
        if let Some(decision) =
            self.existing_decision(txid, digest, DecisionKind::Commit)?
        {
            return Ok(decision);
        }
        let entry = self.require_open(txid, digest)?;
        let prepare = entry.prepare.clone();
        let reference = TxnRef {
            txid: prepare.txid.to_string(),
            digest: prepare.digest,
        };
        // The WAL batch publishes the whole write-set atomically. The decision
        // record follows so an interrupted commit can always roll forward.
        let commit_ms = model::epoch_ms();
        let batch = Batch::new_transaction(
            &self.current.point,
            commit_ms,
            prepare.operations.clone(),
            Some(reference),
        )?;
        self.log.append(&batch)?;
        self.current.advance(&batch)?;
        let decision = Decision::commit(
            self.side.head().seq + 1,
            self.side.head().chain,
            &prepare,
            &batch.point,
            commit_ms,
        )?;
        let record = SideRecord::Decision(decision.clone());
        self.side.append(&record)?;
        self.registry.observe(&record)?;
        Ok(decision)
    }

    pub fn abort_prepared(
        &mut self,
        txid: &TxnId,
        digest: Option<PrepareDigest>,
    ) -> Result<Decision> {
        self.require_writable()?;
        if let Some(decision) =
            self.existing_decision(txid, digest, DecisionKind::Abort)?
        {
            return Ok(decision);
        }
        let entry = self.require_open(txid, digest)?;
        let decision = Decision::abort(
            self.side.head().seq + 1,
            self.side.head().chain,
            &entry.prepare,
        )?;
        let record = SideRecord::Decision(decision.clone());
        self.side.append(&record)?;
        self.registry.observe(&record)?;
        // The write-set never entered the WAL snapshot and never becomes visible.
        Ok(decision)
    }

    /// Return a durable decision for an idempotent same-outcome retry. A retry
    /// that asks for a different outcome, or names a different write-set, is a
    /// conflict and can never reuse the identity.
    fn existing_decision(
        &self,
        txid: &TxnId,
        digest: Option<PrepareDigest>,
        requested: DecisionKind,
    ) -> Result<Option<Decision>> {
        let Some(entry) = self.registry.get(txid) else {
            return Ok(None);
        };
        if let Some(digest) = digest
            && digest != entry.prepare.digest
        {
            return Err(Error::Conflict(format!(
                "transaction {txid} is bound to a different prepared write-set"
            )));
        }
        let Some(decision) = &entry.decision else {
            return Ok(None);
        };
        if decision.kind == requested {
            // Same terminal request: hand back the original decision.
            Ok(Some(decision.clone()))
        } else {
            Err(Error::Conflict(format!(
                "transaction {txid} already reached a terminal decision: {}",
                match decision.kind {
                    DecisionKind::Commit => "committed",
                    DecisionKind::Abort => "aborted",
                }
            )))
        }
    }

    fn require_open(
        &self,
        txid: &TxnId,
        digest: Option<PrepareDigest>,
    ) -> Result<&RegistryEntry> {
        let entry = self
            .registry
            .get(txid)
            .ok_or_else(|| Error::Conflict(format!("unknown prepared transaction {txid}")))?;
        if entry.decision.is_some() {
            return Err(Error::Conflict(format!(
                "transaction {txid} already reached a terminal decision"
            )));
        }
        if let Some(digest) = digest
            && digest != entry.prepare.digest
        {
            return Err(Error::Conflict(format!(
                "decision request for {txid} does not match its prepared write-set"
            )));
        }
        Ok(entry)
    }

    pub fn transaction(&self, txid: &TxnId) -> Option<&RegistryEntry> {
        self.registry.get(txid)
    }

    pub fn side_head(&self) -> SidePoint {
        self.side.head()
    }

    pub fn side_window(&self, after: &SidePoint, credit: usize) -> Result<Vec<SideRecord>> {
        self.side.between(after, credit)
    }

    pub fn side_records(&self) -> Result<Vec<SideRecord>> {
        self.side.all_records()
    }

    pub fn window(&self, after: &Point, through: Lsn, limit: usize) -> Result<Vec<Batch>> {
        self.log.between(after, through, limit)
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        self.log.point(lsn)
    }

    pub fn batch(&self, lsn: Lsn) -> Result<Batch> {
        self.log.read(lsn)
    }

    pub fn journal_reads(&self) -> u64 {
        self.log.read_count()
    }

    pub fn snapshot_at(&self, lsn: Lsn) -> Result<Snapshot> {
        let base = seed::load(&self.root.join("base"))?;
        self.log.replay(base, lsn)
    }

    pub fn record_ack(&mut self, ack: Ack) -> Result<Ack> {
        ack.validate()?;
        self.log.verify(&ack.durable)?;
        self.log.verify(&ack.applied)?;
        self.side.verify(&ack.side)?;
        self.acks.persist(ack)
    }

    pub fn ack(&self, follower: &FollowerId) -> Option<&Ack> {
        self.acks.get(follower)
    }

    pub fn handoff(&self) -> Option<&Handoff> {
        self.fence.as_ref()
    }

    pub fn fence(&mut self, request: Handoff) -> Result<Handoff> {
        if let Some(existing) = &self.fence {
            if existing == &request {
                return Ok(existing.clone());
            }
            return Err(Error::Conflict(
                "source was already fenced for a different handoff".into(),
            ));
        }
        if request.anchor != self.current.point {
            return Err(Error::Conflict(
                "handoff requires the exact current source head".into(),
            ));
        }
        let ack = self
            .ack(&request.follower)
            .ok_or_else(|| Error::Conflict("handoff follower has no cumulative ACK".into()))?;
        if ack.applied != request.anchor || ack.durable != request.anchor {
            return Err(Error::Conflict(
                "handoff follower has not applied the full source head".into(),
            ));
        }
        if ack.side != self.side.head() {
            return Err(Error::Conflict(
                "handoff follower is missing durable transaction records".into(),
            ));
        }
        disk::publish(&self.root.join("fence.v1"), &request.encode())?;
        self.fence = Some(request.clone());
        Ok(request)
    }
}

pub fn read_lineage(root: &Path) -> Result<Lineage> {
    Lineage::decode(&disk::read(&root.join("timeline.v1"), 2048)?)
}
