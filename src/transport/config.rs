use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    primary::journal::MAX_WINDOW_ENTRIES,
};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowConfig {
    pub entries: usize,
}

impl WindowConfig {
    pub fn new(entries: usize) -> Result<Self> {
        if !(1..=MAX_WINDOW_ENTRIES).contains(&entries) {
            return Err(Error::Invalid(format!(
                "entry credit must be in 1..={MAX_WINDOW_ENTRIES}"
            )));
        }
        Ok(Self { entries })
    }

    pub fn write(self, destination: &Path) -> Result<()> {
        disk::publish(
            destination,
            &codec::seal(&format!("RW-WINDOW-v1\nentries\t{}\n", self.entries)),
        )
    }

    pub fn read(path: &Path) -> Result<Self> {
        let bytes = disk::read(path, 256)?;
        let mut lines = Lines::new(&bytes)?;
        lines.tag("RW-WINDOW-v1")?;
        let [label, count] = lines.row()?;
        if label != "entries" {
            return Err(Error::Corrupt("v1 window requires entries".into()));
        }
        lines.finish()?;
        Self::new(codec::number(count, "entry credit")?)
    }
}
