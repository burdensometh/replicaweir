use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    model::{Lsn, Point},
};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

const EXTENSION: &str = ".receipt";
const TAG: &str = "RW-APPLIED-RECEIPT-v1";
const LIST_TAG: &str = "RW-RECEIPTS-v1";
const UNKNOWN: &str = "unknown";
const MAX_RECEIPT_BYTES: usize = 1024;

/// One durable, queryable receipt for a single applied batch.
///
/// `point` is the batch identity (timeline, consecutive LSN and chain hash);
/// `readable_ms` is the first moment the batch's effects became externally
/// readable on this standby. `None` marks a historical moment that the v1
/// single-watermark format never recorded individually.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub point: Point,
    pub readable_ms: Option<u64>,
}

/// Alias naming the same per-batch application receipt.
pub type ApplyReceipt = Receipt;

impl Receipt {
    pub fn new(point: Point, readable_ms: Option<u64>) -> Self {
        Self { point, readable_ms }
    }

    pub fn known(point: Point, readable_ms: u64) -> Self {
        Self {
            point,
            readable_ms: Some(readable_ms),
        }
    }

    pub fn unknown(point: Point) -> Self {
        Self {
            point,
            readable_ms: None,
        }
    }

    pub fn readable_text(&self) -> String {
        self.readable_ms
            .map_or_else(|| UNKNOWN.to_string(), |ms| ms.to_string())
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "{TAG}\n{}\n{}\n",
            codec::point_fields(&self.point),
            self.readable_text()
        ))
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        if data.len() > MAX_RECEIPT_BYTES {
            return Err(Error::Corrupt("receipt exceeds byte budget".into()));
        }
        let mut lines = Lines::new(data)?;
        lines.tag(TAG)?;
        let point = codec::tuple_point(lines.row()?)?;
        let clock = lines.take()?;
        let readable_ms = if clock == UNKNOWN {
            None
        } else {
            Some(codec::number(clock, "receipt readable clock")?)
        };
        lines.finish()?;
        Ok(Self { point, readable_ms })
    }
}

pub fn encode_list(receipts: &[Receipt]) -> Vec<u8> {
    let mut body = format!("{LIST_TAG}\n{}\n", receipts.len());
    for receipt in receipts {
        body.push_str(&format!(
            "{}\n{}\n",
            codec::point_fields(&receipt.point),
            receipt.readable_text()
        ));
    }
    codec::seal(&body)
}

pub fn decode_list(data: &[u8]) -> Result<Vec<Receipt>> {
    let mut lines = Lines::new(data)?;
    lines.tag(LIST_TAG)?;
    let count: usize = codec::number(lines.take()?, "receipt list count")?;
    let mut receipts = Vec::with_capacity(count);
    for _ in 0..count {
        let point = codec::tuple_point(lines.row()?)?;
        let clock = lines.take()?;
        let readable_ms = if clock == UNKNOWN {
            None
        } else {
            Some(codec::number(clock, "receipt readable clock")?)
        };
        receipts.push(Receipt { point, readable_ms });
    }
    lines.finish()?;
    Ok(receipts)
}

/// The immutable per-batch receipt log under `receipts/`.
///
/// Every receipt is its own checksummed, immutably published file named by
/// its zero-padded LSN. Publication is idempotent: an identical receipt is a
/// no-op and a conflicting receipt for an already published batch is rejected,
/// so a published batch can never gain a second receipt or have its first
/// readable moment rewritten.
#[derive(Debug)]
pub struct ReceiptBook {
    directory: PathBuf,
    base: Point,
    receipts: BTreeMap<Lsn, Receipt>,
}

impl ReceiptBook {
    pub fn create(directory: &Path, base: &Point) -> Result<Self> {
        disk::make_dir(directory)?;
        Ok(Self {
            directory: directory.to_path_buf(),
            base: base.clone(),
            receipts: BTreeMap::new(),
        })
    }

    /// Open the receipt directory if it exists. A missing directory means the
    /// node is still in the v1 single-watermark layout and needs migration.
    pub fn open_if_present(directory: &Path, base: &Point) -> Result<Option<Self>> {
        match fs::read_dir(directory) {
            Ok(_) => Ok(Some(Self::open(directory, base)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn open(directory: &Path, base: &Point) -> Result<Self> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(Error::Corrupt("non-UTF-8 receipt filename".into()));
            };
            if name.starts_with(".part-") {
                continue;
            }
            let lsn = parse_name(name)?;
            if !entry.file_type()?.is_file() || files.insert(lsn, entry.path()).is_some() {
                return Err(Error::Corrupt(format!("invalid receipt entry {name}")));
            }
        }
        let mut book = Self {
            directory: directory.to_path_buf(),
            base: base.clone(),
            receipts: BTreeMap::new(),
        };
        for (lsn, path) in files {
            let receipt = Receipt::decode(&disk::read(&path, MAX_RECEIPT_BYTES)?)?;
            if lsn != receipt.point.lsn {
                return Err(Error::Corrupt(format!(
                    "receipt filename disagrees with {}",
                    receipt.point
                )));
            }
            receipt.point.require_timeline(&base.timeline)?;
            if receipt.point.lsn <= base.lsn {
                return Err(Error::Corrupt(
                    "receipt at or below the seed point has no batch identity".into(),
                ));
            }
            book.receipts.insert(lsn, receipt);
        }
        // Receipts are a contiguous prefix of the batches after the seed.
        let mut expected = base.lsn;
        for lsn in book.receipts.keys() {
            if *lsn
                != expected
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("receipt LSN space exhausted".into()))?
            {
                return Err(Error::Corrupt(format!(
                    "receipt log has a gap before LSN {lsn}"
                )));
            }
            expected = *lsn;
        }
        Ok(book)
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn base(&self) -> &Point {
        &self.base
    }

    pub fn len(&self) -> usize {
        self.receipts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.receipts.is_empty()
    }

    pub fn get(&self, lsn: Lsn) -> Option<&Receipt> {
        self.receipts.get(&lsn)
    }

    pub fn iter(&self) -> std::collections::btree_map::Iter<'_, Lsn, Receipt> {
        self.receipts.iter()
    }

    pub fn values(&self) -> impl Iterator<Item = &Receipt> {
        self.receipts.values()
    }

    /// The receipt for the highest applied batch, if any batch receipt exists.
    pub fn frontier(&self) -> Option<&Receipt> {
        self.receipts.last_key_value().map(|(_, receipt)| receipt)
    }

    /// All receipts in the inclusive LSN range. The range must stay inside the
    /// applied receipt prefix.
    pub fn between(&self, from: Lsn, through: Lsn) -> Result<Vec<Receipt>> {
        if from > through {
            return Err(Error::Invalid(format!(
                "receipt range {from}..={through} is reversed"
            )));
        }
        let max = self.frontier().map_or(self.base.lsn, |r| r.point.lsn);
        if from < self.base.lsn + 1 || through > max {
            return Err(Error::Scope(format!(
                "receipt range {from}..={through} is outside applied receipts {}..={max}",
                self.base.lsn + 1
            )));
        }
        Ok(self
            .receipts
            .range((
                std::ops::Bound::Included(from),
                std::ops::Bound::Included(through),
            ))
            .map(|(_, receipt)| receipt.clone())
            .collect())
    }

    /// Publish a receipt as an immutable file. Returns `true` when a new
    /// receipt file was written and `false` when the identical receipt was
    /// already durable.
    pub fn publish(&mut self, receipt: &Receipt) -> Result<bool> {
        let lsn = receipt.point.lsn;
        if let Some(existing) = self.receipts.get(&lsn) {
            if existing == receipt {
                return Ok(false);
            }
            return Err(Error::Conflict(format!(
                "receipt at {lsn} is already published with a different identity or first-readable time"
            )));
        }
        receipt.point.require_timeline(&self.base.timeline)?;
        let expected_next = self
            .frontier()
            .map_or(self.base.lsn, |frontier| frontier.point.lsn)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("LSN space exhausted".into()))?;
        if lsn != expected_next {
            return Err(Error::Conflict(format!(
                "receipt for LSN {lsn} would break ordered publication; expected {expected_next}"
            )));
        }
        let path = self.directory.join(receipt_name(lsn));
        disk::publish(&path, &receipt.encode())?;
        self.receipts.insert(lsn, receipt.clone());
        Ok(true)
    }

    /// Verify every receipt names the exact durable batch in the inbox.
    pub fn verify_against(&self, batch_point: impl Fn(Lsn) -> Result<Point>) -> Result<()> {
        for receipt in self.receipts.values() {
            let known = batch_point(receipt.point.lsn)?;
            if known != receipt.point {
                return Err(Error::Conflict(format!(
                    "receipt identity disagrees with durable batch at {}",
                    receipt.point.lsn
                )));
            }
        }
        Ok(())
    }
}

fn receipt_name(lsn: Lsn) -> String {
    format!("{lsn:020}{EXTENSION}")
}

/// Aliases for the durable receipt log, mirroring the book/store vocabulary.
pub type ReceiptStore = ReceiptBook;
pub type ReceiptLog = ReceiptBook;

fn parse_name(name: &str) -> Result<Lsn> {
    let digits = name
        .strip_suffix(EXTENSION)
        .ok_or_else(|| Error::Corrupt(format!("unexpected receipt file {name}")))?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Corrupt(format!("invalid receipt filename {name}")));
    }
    let lsn = codec::number(digits, "receipt LSN")?;
    if lsn == 0 {
        return Err(Error::Corrupt(
            "receipt cannot name the origin point".into(),
        ));
    }
    Ok(lsn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TimelineId;

    fn point(lsn: Lsn) -> Point {
        Point {
            timeline: TimelineId::new("rcpt").unwrap(),
            lsn,
            chain: codec::digest(format!("receipt-{lsn}").as_bytes()),
        }
    }

    #[test]
    fn receipt_record_round_trips_known_and_unknown_times() {
        for receipt in [Receipt::known(point(1), 4242), Receipt::unknown(point(2))] {
            let data = receipt.encode();
            assert_eq!(Receipt::decode(&data).unwrap(), receipt);
            let text = std::str::from_utf8(&data).unwrap();
            assert!(text.starts_with("RW-APPLIED-RECEIPT-v1\nrcpt\t"));
        }
        let unknown = Receipt::unknown(point(3)).encode();
        assert!(
            std::str::from_utf8(&unknown)
                .unwrap()
                .contains("\nunknown\n")
        );
        let mut corrupted = Receipt::known(point(1), 1).encode();
        corrupted[10] ^= 0xff;
        assert!(Receipt::decode(&corrupted).is_err());
    }

    #[test]
    fn list_codec_round_trips_mixed_times() {
        let receipts = vec![
            Receipt::known(point(1), 7),
            Receipt::unknown(point(2)),
            Receipt::known(point(3), 9),
        ];
        let data = encode_list(&receipts);
        assert_eq!(decode_list(&data).unwrap(), receipts);
    }
}
