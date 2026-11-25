use crate::{Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

pub fn read(path: &Path, max_bytes: usize) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let mut bytes = Vec::new();
    file.take(max_bytes as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > max_bytes {
        return Err(Error::Corrupt(format!(
            "{} exceeds {} bytes",
            path.display(),
            max_bytes
        )));
    }
    Ok(bytes)
}

pub fn read_optional(path: &Path, max_bytes: usize) -> Result<Option<Vec<u8>>> {
    match read(path, max_bytes) {
        Ok(data) => Ok(Some(data)),
        Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn parent_of(path: &Path) -> Result<&Path> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::Invalid(format!("{} requires a parent", path.display())))?;
    Ok(if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    })
}

pub fn make_dir(path: &Path) -> Result<()> {
    fs::create_dir(path)?;
    sync_dir(parent_of(path)?)
}

pub fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => sync_dir(parent_of(path)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    write_transaction(path, bytes, false)
}

pub fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    write_transaction(path, bytes, true)
}

fn write_transaction(path: &Path, bytes: &[u8], immutable: bool) -> Result<()> {
    let parent = parent_of(path)?;
    let (mut file, temp) = temporary(parent, ".part")?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        if immutable {
            fs::hard_link(&temp, path)?;
            fs::remove_file(&temp)?;
        } else {
            fs::rename(&temp, path)?;
        }
        sync_dir(parent)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn temporary(path: &Path, prefix: &str) -> Result<(File, PathBuf)> {
    loop {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let temp = path.join(format!("{prefix}-{}-{sequence}", std::process::id()));
        match OpenOptions::new().create_new(true).write(true).open(&temp) {
            Ok(file) => return Ok((file, temp)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    }
}

pub fn stage_directory(destination: &Path, write: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    let parent = parent_of(destination)?;
    if destination.exists() {
        return Err(Error::Conflict(format!(
            "{} already exists",
            destination.display()
        )));
    }
    let staged = loop {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(".stage-{}-{sequence}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => break path,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    };
    let result = (|| {
        write(&staged)?;
        sync_dir(&staged)?;
        // A nonempty existing destination cannot be replaced by rename on Linux.
        if destination.exists() {
            return Err(Error::Conflict(format!(
                "{} already exists",
                destination.display()
            )));
        }
        fs::rename(&staged, destination)?;
        sync_dir(parent)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(staged);
    }
    result
}

pub struct WriterLock(File);

impl WriterLock {
    pub fn acquire(root: &Path) -> Result<Self> {
        let path = root.join("writer.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self(file)),
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::Conflict(format!(
                "{} is already open for writes",
                root.display()
            ))),
            Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }
}

impl Drop for WriterLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}
