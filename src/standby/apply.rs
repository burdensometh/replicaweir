use crate::{
    Error, Result,
    codec::{self, Lines},
    disk,
    model::Point,
};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    pub point: Point,
    pub changed_ms: u64,
}

impl Applied {
    pub fn read(root: &Path) -> Result<Self> {
        Self::read_file(&root.join("applied.v1"))
    }

    pub fn read_intent(path: &Path) -> Result<Self> {
        Self::read_file(path)
    }

    fn read_file(path: &Path) -> Result<Self> {
        let data = disk::read(path, 1024)?;
        let mut lines = Lines::new(&data)?;
        lines.tag("RW-APPLIED-v1")?;
        let point = codec::tuple_point(lines.row()?)?;
        let changed_ms = codec::number(lines.take()?, "apply clock")?;
        lines.finish()?;
        Ok(Self { point, changed_ms })
    }

    pub fn create(&self, root: &Path) -> Result<()> {
        disk::publish(&root.join("applied.v1"), &self.encode())
    }

    pub fn publish(&self, root: &Path) -> Result<()> {
        disk::replace(&root.join("applied.v1"), &self.encode())
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-APPLIED-v1\n{}\n{}\n",
            codec::point_fields(&self.point),
            self.changed_ms
        ))
    }
}

pub fn check_interval(durable: &Point, applied: &Point) -> Result<()> {
    applied.require_timeline(&durable.timeline)?;
    if durable.lsn < applied.lsn {
        return Err(Error::Corrupt(
            "applied state is past the durable inbox".into(),
        ));
    }
    Ok(())
}
