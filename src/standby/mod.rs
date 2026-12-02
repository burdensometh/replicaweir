mod apply;
pub mod receipt;

pub use receipt::{
    ApplyReceipt, Receipt, ReceiptBook, ReceiptLog, ReceiptStore,
    decode_list as decode_receipt_list, encode_list as encode_receipt_list,
};

/// Plural module alias for the per-batch receipt log.
pub mod receipts {
    pub use super::receipt::{
        ApplyReceipt, Receipt, ReceiptBook, ReceiptLog, ReceiptStore, decode_list, encode_list,
    };
}

use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    fault::{Fault, Stage},
    model::{self, Batch, Lsn, Point, Snapshot},
    primary::{ack::Ack, journal::Journal},
    seed,
    timeline::{self, FollowerId, Handoff, Role},
};
use apply::Applied;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub follower: FollowerId,
    pub base: Point,
    pub durable: Point,
    pub applied: Point,
    pub last_applied_ms: u64,
    pub role: Role,
}

impl Progress {
    pub fn ack(&self) -> Ack {
        Ack {
            follower: self.follower.clone(),
            durable: self.durable.clone(),
            applied: self.applied.clone(),
        }
    }

    pub fn pending(&self) -> u64 {
        self.durable.lsn - self.applied.lsn
    }
}

pub struct Standby {
    root: PathBuf,
    follower: FollowerId,
    inbox: Journal,
    base: Snapshot,
    current: Snapshot,
    applied: Applied,
    receipts: ReceiptBook,
    role: Role,
    requires_reopen: bool,
    _lock: disk::WriterLock,
}

impl Standby {
    pub fn create(root: &Path, follower: FollowerId, package: &Path) -> Result<Progress> {
        let snapshot = seed::load(package)?;
        Self::install(root, follower, &snapshot)?;
        Ok(Self::open(root)?.progress())
    }

    pub fn install(root: &Path, follower: FollowerId, snapshot: &Snapshot) -> Result<()> {
        disk::stage_directory(root, |stage| {
            disk::publish(
                &stage.join("node.v1"),
                &codec::seal(&format!("RW-STANDBY-v1\n{follower}\n")),
            )?;
            seed::write(&stage.join("base"), snapshot, seed::DEFAULT_CHUNK_ROWS)?;
            Journal::create(&stage.join("inbox"))?;
            ReceiptBook::create(&stage.join("receipts"), &snapshot.point)?;
            Applied {
                point: snapshot.point.clone(),
                changed_ms: model::epoch_ms(),
            }
            .create(stage)?;
            timeline::create_role(stage)
        })
    }

    pub fn open(root: &Path) -> Result<Self> {
        let lock = disk::WriterLock::acquire(root)?;
        let follower = read_id(root)?;
        let base = seed::load(&root.join("base"))?;
        let inbox = Journal::open(&root.join("inbox"), &base.point)?;
        // The v1 cumulative watermark remains the compatibility anchor and the
        // recorded time of the last applied batch.
        let legacy = Applied::read(root)?;
        inbox.verify(&legacy.point)?;
        apply::check_interval(inbox.head(), &legacy.point)?;

        let mut receipts = match ReceiptBook::open_if_present(&root.join("receipts"), &base.point)?
        {
            Some(book) => book,
            None => ReceiptBook::create(&root.join("receipts"), &base.point)?,
        };
        migrate_v1_prefix(&mut receipts, &inbox, &legacy)?;
        receipts.verify_against(|lsn| inbox.point(lsn).cloned())?;

        // Receipts are the authoritative applied frontier: every published
        // receipt is durable evidence that a batch became readable.
        let applied_point = receipts
            .frontier()
            .map_or_else(|| legacy.point.clone(), |receipt| receipt.point.clone());
        apply::check_interval(inbox.head(), &applied_point)?;
        inbox.verify(&applied_point)?;
        let applied_time = receipts
            .frontier()
            .and_then(|receipt| receipt.readable_ms)
            .unwrap_or(legacy.changed_ms);
        let applied = Applied {
            point: applied_point.clone(),
            changed_ms: applied_time,
        };
        // A crash between the immutable receipt and the mutable v1 watermark
        // leaves receipts ahead; repair the mirror. A pure v1 migration keeps
        // the original applied.v1 bytes untouched.
        if applied.point != legacy.point {
            applied.publish(root)?;
        }

        let current = inbox.replay(base.clone(), applied.point.lsn)?;
        let role = timeline::role(root)?;
        if let Role::Primary(handoff) = &role {
            if handoff.follower != follower
                || handoff.anchor != current.point
                || handoff.anchor != *inbox.head()
            {
                return Err(Error::Corrupt(
                    "promoted node differs from its frozen standby".into(),
                ));
            }
            timeline::verify_promoted(root, handoff)?;
        }
        Ok(Self {
            root: root.to_path_buf(),
            follower,
            inbox,
            base,
            current,
            applied,
            receipts,
            role,
            requires_reopen: false,
            _lock: lock,
        })
    }

    pub fn progress(&self) -> Progress {
        let last_applied_ms = self
            .receipts
            .frontier()
            .and_then(|receipt| receipt.readable_ms)
            .unwrap_or(self.applied.changed_ms);
        Progress {
            follower: self.follower.clone(),
            base: self.base.point.clone(),
            durable: self.inbox.head().clone(),
            applied: self.applied.point.clone(),
            last_applied_ms,
            role: self.role.clone(),
        }
    }

    /// The durable per-batch receipt log.
    pub fn receipts(&self) -> &ReceiptBook {
        &self.receipts
    }

    /// Alias for [`Standby::receipts`].
    pub fn apply_receipts(&self) -> &ReceiptBook {
        &self.receipts
    }

    /// The receipt for one applied batch, if its receipt is durable.
    pub fn receipt(&self, lsn: Lsn) -> Option<&Receipt> {
        self.receipts.get(lsn)
    }

    /// Alias for [`Standby::receipt`].
    pub fn apply_receipt(&self, lsn: Lsn) -> Option<&Receipt> {
        self.receipts.get(lsn)
    }

    /// Query receipts over an inclusive LSN range of the applied prefix.
    pub fn receipt_range(&self, from: Lsn, through: Lsn) -> Result<Vec<Receipt>> {
        self.receipts.between(from, through)
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.current
    }

    pub fn snapshot_at(&self, lsn: Lsn) -> Result<Snapshot> {
        if lsn > self.applied.point.lsn {
            return Err(Error::Scope(format!("point {lsn} has not been applied")));
        }
        self.inbox.replay(self.base.clone(), lsn)
    }

    pub fn point(&self, lsn: Lsn) -> Result<&Point> {
        self.inbox.point(lsn)
    }

    pub fn received(&self, lsn: Lsn) -> Result<Batch> {
        self.inbox.read(lsn)
    }

    pub fn journal_reads(&self) -> u64 {
        self.inbox.read_count()
    }

    fn require_replica(&self) -> Result<()> {
        if self.requires_reopen {
            return Err(Error::Conflict(
                "replica needs to reopen after a storage error".into(),
            ));
        }
        if !matches!(self.role, Role::Standby) {
            return Err(Error::Conflict(
                "promoted node cannot receive or apply old source batches".into(),
            ));
        }
        if timeline::pending(&self.root)?.is_some() {
            return Err(Error::Conflict(
                "handoff pending; resume promotion before ingesting".into(),
            ));
        }
        Ok(())
    }

    pub fn receive(&mut self, batch: &Batch) -> Result<bool> {
        self.require_replica()?;
        batch.point.require_timeline(&self.base.point.timeline)?;
        if batch.point.lsn <= self.inbox.head().lsn {
            if batch.point.lsn <= self.base.point.lsn {
                return Err(Error::Scope(
                    "received batch is at or below the seed".into(),
                ));
            }
            self.inbox.verify(&batch.point)?;
            if self.inbox.read(batch.point.lsn)? != *batch {
                return Err(Error::Conflict(
                    "conflicting repeat of durable batch".into(),
                ));
            }
            return Ok(false);
        }
        let result = self.inbox.append(batch);
        if matches!(result, Err(Error::Io(_))) {
            self.requires_reopen = true;
        }
        result?;
        Ok(true)
    }

    pub fn apply(&mut self, limit: usize, fault: &mut Fault) -> Result<usize> {
        self.apply_at(limit, model::epoch_ms(), fault)
    }

    pub fn apply_at(&mut self, limit: usize, time_ms: u64, fault: &mut Fault) -> Result<usize> {
        self.require_replica()?;
        let count = usize::try_from(self.inbox.head().lsn - self.applied.point.lsn)
            .unwrap_or(usize::MAX)
            .min(limit);
        for _ in 0..count {
            let next_lsn = self.applied.point.next_lsn()?;
            let batch = self.inbox.read(next_lsn)?;
            batch.follows(&self.current.point)?;
            // The immutable receipt is the durable commit of the batch's first
            // externally readable moment. It is published before the mutable
            // watermark and the in-memory view advance, so a crash at any point
            // leaves either a complete receipt prefix or no receipt for the
            // batch; reopening never duplicates or rewrites a published one.
            let receipt = Receipt::known(batch.point.clone(), time_ms);
            let receipt_result = self.receipts.publish(&receipt);
            if matches!(receipt_result, Err(Error::Io(_))) {
                self.requires_reopen = true;
            }
            receipt_result?;
            // Mirror the cumulative v1 watermark for older readers and ACKs.
            let applied = Applied {
                point: batch.point.clone(),
                changed_ms: time_ms,
            };
            let watermark_result = applied.publish(&self.root);
            if matches!(watermark_result, Err(Error::Io(_))) {
                self.requires_reopen = true;
            }
            watermark_result?;
            self.current.advance(&batch)?;
            self.applied = applied;
            fault.check(Stage::AfterApply)?;
        }
        Ok(count)
    }

    pub(crate) fn promote(&mut self, handoff: &Handoff, fault: &mut Fault) -> Result<()> {
        let progress = self.progress();
        timeline::promote(&self.root, &progress, self.snapshot(), handoff, fault)?;
        self.role = Role::Primary(handoff.clone());
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn requires_reopen(&self) -> bool {
        self.requires_reopen
    }
}

fn read_id(root: &Path) -> Result<FollowerId> {
    let data = disk::read(&root.join("node.v1"), 1024)?;
    let mut lines = Lines::new(&data)?;
    lines.tag("RW-STANDBY-v1")?;
    let follower = FollowerId::new(lines.take()?)?;
    lines.finish()?;
    Ok(follower)
}

/// Complete a v1 single-watermark -> per-batch receipt upgrade.
///
/// The legacy `applied.v1` names the last applied batch and its recorded apply
/// time. Receipts already present (a native log or a prefix left by an
/// interrupted upgrade) are validated and never rewritten or duplicated. Every
/// missing receipt in the applied prefix is published in order: the watermark
/// batch inherits the recorded time as its first-readable moment, while earlier
/// batches whose individual moments were never recorded are marked unknown.
fn migrate_v1_prefix(book: &mut ReceiptBook, inbox: &Journal, legacy: &Applied) -> Result<()> {
    let mut lsn = book.base().lsn;
    while lsn < legacy.point.lsn {
        lsn = lsn
            .checked_add(1)
            .ok_or_else(|| Error::Corrupt("receipt LSN space exhausted".into()))?;
        if book.get(lsn).is_some() {
            continue;
        }
        let batch = inbox.read(lsn)?;
        if batch.point.lsn != lsn {
            return Err(Error::Corrupt(format!(
                "inbox batch at {lsn} is named {}",
                batch.point
            )));
        }
        let readable_ms = if lsn == legacy.point.lsn {
            Some(legacy.changed_ms)
        } else {
            None
        };
        book.publish(&Receipt::new(batch.point.clone(), readable_ms))?;
    }
    Ok(())
}
