use crate::{
    Error, Result,
    codec::{self, Digest, Lines},
    model::{self, Point, Rows, Snapshot},
    txn::{SidePoint, SideRecord, MAX_SEED_PREPARES},
};
use std::fmt::Write;

pub const DEFAULT_CHUNK_ROWS: usize = 32;
pub const MAX_CHUNK_ROWS: usize = 128;
pub const MAX_CHUNKS: usize = 8192;
const MAX_PACKAGE_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_CHUNK_BYTES: usize =
    MAX_CHUNK_ROWS * (2 * (model::MAX_KEY + model::MAX_VALUE) + 4) + 1024;
pub const MAX_MANIFEST_BYTES: usize = MAX_CHUNKS * (4 * model::MAX_KEY + 160) + 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkInfo {
    pub index: usize,
    pub rows: usize,
    pub first: Vec<u8>,
    pub last: Vec<u8>,
    pub bytes: usize,
    pub digest: Digest,
}

/// Descriptor for one transaction side record bundled in a seed package. The
/// seed must carry every write-set still unresolved at the seed point so a new
/// standby can later decide those transactions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRecordInfo {
    pub seq: u64,
    pub bytes: usize,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub point: Point,
    pub row_count: usize,
    pub row_digest: Digest,
    pub chunks: Vec<ChunkInfo>,
    pub transactions: Vec<TxnRecordInfo>,
    pub side: SidePoint,
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = format!(
            "RW-SEED-v1\n{}\n{}\t{}\t{}\n",
            codec::point_fields(&self.point),
            self.row_count,
            self.row_digest,
            self.chunks.len()
        );
        for chunk in &self.chunks {
            writeln!(
                out,
                "{}\t{}\t{}\t{}\t{}\t{}",
                chunk.index,
                chunk.rows,
                chunk.bytes,
                codec::hex(&chunk.first),
                codec::hex(&chunk.last),
                chunk.digest
            )
            .expect("writing to string");
        }
        writeln!(
            out,
            "txn\t{}\t{}",
            self.side.encode_fields(),
            self.transactions.len()
        )
        .expect("writing to string");
        for record in &self.transactions {
            writeln!(out, "{}\t{}\t{}", record.seq, record.bytes, record.digest)
                .expect("writing to string");
        }
        codec::seal(&out)
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        if data.len() > MAX_MANIFEST_BYTES {
            return Err(Error::Corrupt("seed manifest exceeds size limit".into()));
        }
        let mut lines = Lines::new(data)?;
        lines.tag("RW-SEED-v1")?;
        let point = codec::tuple_point(lines.row()?)?;
        let [row_count, row_digest, count] = lines.row()?;
        let count: usize = codec::number(count, "chunk count")?;
        if count > MAX_CHUNKS {
            return Err(Error::Corrupt("seed exceeds chunk count limit".into()));
        }
        let mut chunks = Vec::<ChunkInfo>::with_capacity(count);
        let mut total = 0;
        let mut bundle_bytes = 0usize;
        for i in 0..count {
            let [index, rows, bytes, first, last, digest] = lines.row()?;
            let chunk = ChunkInfo {
                index: codec::number(index, "chunk index")?,
                rows: codec::number(rows, "chunk rows")?,
                bytes: codec::number(bytes, "chunk bytes")?,
                first: codec::unhex(first)?,
                last: codec::unhex(last)?,
                digest: codec::parse_digest(digest)?,
            };
            model::validate_key(&chunk.first)?;
            model::validate_key(&chunk.last)?;
            if chunk.index != i
                || !(1..=MAX_CHUNK_ROWS).contains(&chunk.rows)
                || !(1..=MAX_CHUNK_BYTES).contains(&chunk.bytes)
                || chunk.first > chunk.last
                || chunks
                    .last()
                    .is_some_and(|previous| previous.last >= chunk.first)
            {
                return Err(Error::Corrupt(format!("invalid chunk span at {i}")));
            }
            total += chunk.rows;
            bundle_bytes += chunk.bytes;
            if bundle_bytes > MAX_PACKAGE_BYTES {
                return Err(Error::Corrupt("seed bundle exceeds v1 byte limit".into()));
            }
            chunks.push(chunk);
        }
        let [label, side_seq, side_chain, txn_count] = lines.row()?;
        if label != "txn" {
            return Err(Error::Corrupt(
                "seed manifest missing its transaction section".into(),
            ));
        }
        let side = SidePoint::decode_fields(&format!("{side_seq}\t{side_chain}"))?;
        let txn_count: usize = codec::number(txn_count, "transaction count")?;
        if txn_count > MAX_SEED_PREPARES {
            return Err(Error::Corrupt(
                "seed carries too many transaction records".into(),
            ));
        }
        let mut transactions = Vec::with_capacity(txn_count);
        let mut expected_seq = 1;
        for _ in 0..txn_count {
            let [seq, bytes, digest] = lines.row()?;
            let seq = codec::number(seq, "transaction sequence")?;
            if seq != expected_seq {
                return Err(Error::Corrupt(
                    "seed transaction records are not contiguous".into(),
                ));
            }
            expected_seq += 1;
            transactions.push(TxnRecordInfo {
                seq,
                bytes: codec::number(bytes, "transaction record bytes")?,
                digest: codec::parse_digest(digest)?,
            });
        }
        if txn_count == 0 && side != SidePoint::default() {
            return Err(Error::Corrupt(
                "seed side frontier is non-zero without transaction records".into(),
            ));
        }
        if txn_count != 0 && side.seq != expected_seq - 1 {
            return Err(Error::Corrupt(
                "seed side frontier disagrees with its transaction records".into(),
            ));
        }
        lines.finish()?;
        if total != codec::number(row_count, "seed rows")? {
            return Err(Error::Corrupt(
                "manifest row count disagrees with chunk counts".into(),
            ));
        }
        Ok(Self {
            point,
            row_count: total,
            row_digest: codec::parse_digest(row_digest)?,
            chunks,
            transactions,
            side,
        })
    }
}

pub fn chunk_name(index: usize) -> String {
    format!("chunk-{index:06}.v1")
}

type Entry<'a> = (&'a Vec<u8>, &'a Vec<u8>);

pub fn encode(
    snapshot: &Snapshot,
    chunk_rows: usize,
    side_records: &[SideRecord],
) -> Result<(Manifest, Vec<Vec<u8>>)> {
    if !(1..=MAX_CHUNK_ROWS).contains(&chunk_rows) {
        return Err(Error::Invalid(format!(
            "chunk rows must be in 1..={MAX_CHUNK_ROWS}"
        )));
    }
    if snapshot.rows.len().div_ceil(chunk_rows) > MAX_CHUNKS {
        return Err(Error::Invalid(
            "too many seed chunks; use a larger chunk".into(),
        ));
    }
    if side_records.len() > MAX_SEED_PREPARES {
        return Err(Error::Invalid(
            "too many transaction records for a seed package".into(),
        ));
    }
    let mut chunks = Vec::new();
    let mut metadata = Vec::new();
    let mut rows = Vec::<Entry>::with_capacity(chunk_rows);
    let mut encoded_budget = 0;
    for row in &snapshot.rows {
        model::validate_key(row.0)?;
        model::validate_value(row.1)?;
        encoded_budget += 2 * (row.0.len() + row.1.len()) + 128;
        if encoded_budget > MAX_PACKAGE_BYTES {
            return Err(Error::Invalid(
                "snapshot exceeds v1 seed byte budget".into(),
            ));
        }
        rows.push(row);
        if rows.len() == chunk_rows {
            push_chunk(&mut chunks, &mut metadata, &rows);
            rows.clear();
        }
    }
    if !rows.is_empty() {
        push_chunk(&mut chunks, &mut metadata, &rows);
    }
    let mut transactions = Vec::with_capacity(side_records.len());
    let mut expected_seq = 1;
    for record in side_records {
        if record.seq() != expected_seq {
            return Err(Error::Corrupt(
                "seed transaction side log is not a contiguous prefix".into(),
            ));
        }
        expected_seq += 1;
        let bytes = record.encode();
        transactions.push(TxnRecordInfo {
            seq: record.seq(),
            bytes: bytes.len(),
            digest: codec::digest(&bytes),
        });
    }
    let side = side_records.last().map_or(SidePoint::default(), |record| SidePoint {
        seq: record.seq(),
        chain: record.chain(),
    });
    let manifest = Manifest {
        point: snapshot.point.clone(),
        row_count: snapshot.rows.len(),
        row_digest: snapshot.row_digest(),
        chunks: metadata,
        transactions,
        side,
    };
    Ok((manifest, chunks))
}

fn push_chunk(chunks: &mut Vec<Vec<u8>>, metadata: &mut Vec<ChunkInfo>, rows: &[Entry<'_>]) {
    let index = chunks.len();
    let mut out = format!("RW-CHUNK-v1\n{index}\t{}\n", rows.len());
    for (key, value) in rows {
        writeln!(out, "{}\t{}", codec::hex(key), codec::hex(value)).expect("writing to string");
    }
    let bytes = codec::seal(&out);
    metadata.push(ChunkInfo {
        index,
        rows: rows.len(),
        first: rows[0].0.clone(),
        last: rows[rows.len() - 1].0.clone(),
        bytes: bytes.len(),
        digest: codec::digest(&bytes),
    });
    chunks.push(bytes)
}

pub fn decode_chunk(info: &ChunkInfo, data: &[u8]) -> Result<Rows> {
    if data.len() != info.bytes || codec::digest(data) != info.digest {
        return Err(Error::Corrupt(format!(
            "seed chunk {} content differs",
            info.index
        )));
    }
    let mut lines = Lines::new(data)?;
    lines.tag("RW-CHUNK-v1")?;
    let [index, count] = lines.row()?;
    if codec::number::<usize>(index, "chunk index")? != info.index
        || codec::number::<usize>(count, "chunk rows")? != info.rows
    {
        return Err(Error::Corrupt(
            "seed chunk envelope disagrees with manifest".into(),
        ));
    }
    let mut rows = Rows::new();
    for _ in 0..info.rows {
        let [key, value] = lines.row()?;
        let key = codec::unhex(key)?;
        let value = codec::unhex(value)?;
        model::validate_key(&key)?;
        model::validate_value(&value)?;
        if rows
            .last_key_value()
            .is_some_and(|(prior, _)| prior >= &key)
        {
            return Err(Error::Corrupt(
                "seed chunk keys are not strictly ordered".into(),
            ));
        }
        rows.insert(key, value);
    }
    lines.finish()?;
    let first = rows.first_key_value().map(|(key, _)| key);
    let last = rows.last_key_value().map(|(key, _)| key);
    if first != Some(&info.first) || last != Some(&info.last) {
        return Err(Error::Corrupt(format!(
            "seed chunk {} has wrong key boundaries",
            info.index
        )));
    }
    Ok(rows)
}

pub fn assemble(manifest: &Manifest, chunks: &[Vec<u8>]) -> Result<Snapshot> {
    if chunks.len() != manifest.chunks.len() {
        return Err(Error::Corrupt("wrong number of seed chunks".into()));
    }
    let mut rows = Rows::new();
    for (info, bytes) in manifest.chunks.iter().zip(chunks) {
        rows.append(&mut decode_chunk(info, bytes)?);
    }
    let view = Snapshot {
        point: manifest.point.clone(),
        rows,
    };
    if view.rows.len() != manifest.row_count || view.row_digest() != manifest.row_digest {
        return Err(Error::Corrupt(
            "seed rows do not close over manifest".into(),
        ));
    }
    Ok(view)
}
