mod format;

pub use format::{
    ChunkInfo, DEFAULT_CHUNK_ROWS, MAX_CHUNK_BYTES, MAX_CHUNK_ROWS, MAX_MANIFEST_BYTES, Manifest,
    assemble, chunk_name, decode_chunk, encode,
};

use crate::{Error, Result, disk, model::Snapshot};
use std::{collections::BTreeSet, fs, io::ErrorKind, path::Path};

const MANIFEST_NAME: &str = "manifest.v1";

pub fn write(destination: &Path, view: &Snapshot, chunk_rows: usize) -> Result<Manifest> {
    let (manifest, encoded) = encode(view, chunk_rows)?;
    publish_validated(destination, &manifest, &encoded)?;
    Ok(manifest)
}

pub fn store(destination: &Path, manifest: &Manifest, chunks: &[Vec<u8>]) -> Result<()> {
    let manifest = &Manifest::decode(&manifest.encode())?;
    assemble(manifest, chunks)?;
    publish_validated(destination, manifest, chunks)
}

fn publish_validated(destination: &Path, manifest: &Manifest, chunks: &[Vec<u8>]) -> Result<()> {
    disk::stage_directory(destination, |stage| {
        for (info, bytes) in manifest.chunks.iter().zip(chunks) {
            disk::publish(&stage.join(chunk_name(info.index)), bytes)?;
        }
        disk::publish(&stage.join(MANIFEST_NAME), &manifest.encode())
    })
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
    let closure_error = if all_read
        && (rows.len() != manifest.row_count
            || crate::model::row_digest(&rows) != manifest.row_digest)
    {
        Some("seed rows do not close over manifest".into())
    } else {
        None
    };
    Ok(SeedReport {
        manifest,
        chunks,
        extra,
        closure_error,
    })
}

fn extra_files(path: &Path, manifest: &Manifest) -> Result<Vec<String>> {
    let mut expected = BTreeSet::from([MANIFEST_NAME.to_string()]);
    expected.extend(manifest.chunks.iter().map(|info| chunk_name(info.index)));
    let mut extras = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !expected.contains(&name) {
            extras.push(name);
        }
    }
    extras.sort();
    Ok(extras)
}
