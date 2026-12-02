mod format;

pub use format::{
    ChunkInfo, DEFAULT_CHUNK_ROWS, MAX_CHUNK_BYTES, MAX_CHUNK_ROWS, MAX_MANIFEST_BYTES, Manifest,
    TxnRecordInfo, assemble, chunk_name, decode_chunk, encode,
};

use crate::{Error, Result, disk, model::Snapshot, txn::SideRecord};
use std::{collections::BTreeSet, fs, io::ErrorKind, path::Path};

const MANIFEST_NAME: &str = "manifest.v1";
pub(crate) const TXN_DIR: &str = "txn";
const TXN_PREFIX: &str = "txn-";

pub fn write(destination: &Path, view: &Snapshot, chunk_rows: usize) -> Result<Manifest> {
    write_with_side(destination, view, chunk_rows, &[])
}

pub fn write_with_side(
    destination: &Path,
    view: &Snapshot,
    chunk_rows: usize,
    side_records: &[SideRecord],
) -> Result<Manifest> {
    let (manifest, encoded) = encode(view, chunk_rows, side_records)?;
    publish_validated(destination, &manifest, &encoded, side_records)?;
    Ok(manifest)
}

pub fn store(destination: &Path, manifest: &Manifest, chunks: &[Vec<u8>]) -> Result<()> {
    let manifest = &Manifest::decode(&manifest.encode())?;
    assemble(manifest, chunks)?;
    publish_validated(destination, manifest, chunks, &[])
}

pub fn store_with_side(
    destination: &Path,
    manifest: &Manifest,
    chunks: &[Vec<u8>],
    side_records: &[SideRecord],
) -> Result<()> {
    let manifest = &Manifest::decode(&manifest.encode())?;
    assemble(manifest, chunks)?;
    if side_records.len() != manifest.transactions.len() {
        return Err(Error::Corrupt(
            "seed transaction count disagrees with its manifest".into(),
        ));
    }
    publish_validated(destination, manifest, chunks, side_records)
}

fn publish_validated(
    destination: &Path,
    manifest: &Manifest,
    chunks: &[Vec<u8>],
    side_records: &[SideRecord],
) -> Result<()> {
    disk::stage_directory(destination, |stage| {
        for (info, bytes) in manifest.chunks.iter().zip(chunks) {
            disk::publish(&stage.join(chunk_name(info.index)), bytes)?;
        }
        if manifest.transactions.is_empty() {
            if !side_records.is_empty() {
                return Err(Error::Corrupt(
                    "seed manifest lost its transaction descriptors".into(),
                ));
            }
        } else {
            let txn_dir = stage.join(TXN_DIR);
            disk::make_dir(&txn_dir)?;
            for (info, record) in manifest.transactions.iter().zip(side_records) {
                if record.seq() != info.seq || record.encode().len() != info.bytes {
                    return Err(Error::Corrupt(
                        "seed transaction descriptor disagrees with its record".into(),
                    ));
                }
                disk::publish(&txn_dir.join(txn_name(info.seq)), &record.encode())?;
            }
        }
        disk::publish(&stage.join(MANIFEST_NAME), &manifest.encode())
    })
}

pub(crate) fn txn_name(seq: u64) -> String {
    format!("{TXN_PREFIX}{seq:020}.v1")
}

pub fn manifest(path: &Path) -> Result<Manifest> {
    Manifest::decode(&disk::read(&path.join(MANIFEST_NAME), MAX_MANIFEST_BYTES)?)
}

pub fn load(path: &Path) -> Result<Snapshot> {
    let manifest = manifest(path)?;
    let extras = extra_files(path, &manifest)?;
    if !extras.is_empty() {
        return Err(Error::Corrupt(format!(
            "unexpected seed files: {}",
            extras.join(", ")
        )));
    }
    let chunks = manifest
        .chunks
        .iter()
        .map(|info| disk::read(&path.join(chunk_name(info.index)), info.bytes))
        .collect::<Result<Vec<_>>>()?;
    assemble(&manifest, &chunks)
}

/// Load and verify the transaction side records bundled in a seed package.
pub fn load_side(path: &Path) -> Result<Vec<SideRecord>> {
    let manifest = manifest(path)?;
    let mut records = Vec::with_capacity(manifest.transactions.len());
    for info in &manifest.transactions {
        let data = disk::read(&path.join(TXN_DIR).join(txn_name(info.seq)), info.bytes)?;
        let record = SideRecord::decode(&data)?;
        if record.seq() != info.seq
            || data.len() != info.bytes
            || crate::codec::digest(&data) != info.digest
        {
            return Err(Error::Corrupt(format!(
                "seed transaction record {} fails its descriptor",
                info.seq
            )));
        }
        records.push(record);
    }
    Ok(records)
}

#[derive(Debug, PartialEq, Eq)]
pub enum ChunkState {
    Verified,
    Missing,
    Invalid(String),
}

#[derive(Debug, PartialEq, Eq)]
pub struct SeedReport {
    pub manifest: Manifest,
    pub chunks: Vec<ChunkState>,
    pub extra: Vec<String>,
    pub closure_error: Option<String>,
}

impl SeedReport {
    pub fn complete(&self) -> bool {
        self.extra.is_empty()
            && self
                .chunks
                .iter()
                .all(|state| matches!(state, ChunkState::Verified))
            && self.closure_error.is_none()
    }
}

pub fn check(path: &Path) -> Result<SeedReport> {
    let manifest = manifest(path)?;
    let extra = extra_files(path, &manifest)?;
    let mut chunks = Vec::with_capacity(manifest.chunks.len());
    let mut rows = crate::model::Rows::new();
    for info in &manifest.chunks {
        let state = match disk::read(&path.join(chunk_name(info.index)), info.bytes) {
            Ok(data) => match decode_chunk(info, &data) {
                Ok(mut decoded) => {
                    rows.append(&mut decoded);
                    ChunkState::Verified
                }
                Err(error) => ChunkState::Invalid(error.to_string()),
            },
            Err(Error::Io(error)) if error.kind() == ErrorKind::NotFound => ChunkState::Missing,
            Err(error) => ChunkState::Invalid(error.to_string()),
        };
        chunks.push(state);
    }
    let all_read = chunks.iter().all(|state| *state == ChunkState::Verified);
    let mut closure_error = if all_read
        && (rows.len() != manifest.row_count
            || crate::model::row_digest(&rows) != manifest.row_digest)
    {
        Some("seed rows do not close over manifest".into())
    } else {
        None
    };
    // Transaction side records are part of the package contract: every
    // descriptor must resolve to a checksummed record at its own path.
    if let Err(error) = verify_side_package(path, &manifest) {
        closure_error.get_or_insert_with(|| error.to_string());
    }
    Ok(SeedReport {
        manifest,
        chunks,
        extra,
        closure_error,
    })
}

fn verify_side_package(path: &Path, manifest: &Manifest) -> Result<()> {
    let records = load_side(path)?;
    if records.len() != manifest.transactions.len() || manifest.side.seq != records.len() as u64 {
        return Err(Error::Corrupt(
            "seed transaction package does not match its manifest".into(),
        ));
    }
    crate::txn::Registry::replay(&records)?.require_complete()?;
    Ok(())
}

fn extra_files(path: &Path, manifest: &Manifest) -> Result<Vec<String>> {
    let mut expected = BTreeSet::from([MANIFEST_NAME.to_string()]);
    expected.extend(manifest.chunks.iter().map(|info| chunk_name(info.index)));
    let mut extras = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !expected.contains(&name) && name != TXN_DIR {
            extras.push(name);
        }
    }
    extras.sort();
    Ok(extras)
}

