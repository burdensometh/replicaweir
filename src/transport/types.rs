use crate::{
    Error, Result,
    codec::{self, Lines},
    model::{self, Lsn, Point},
    primary::{
        PrimaryStatus,
        commit::{AckMode, RequestId},
    },
    standby::Progress,
    timeline::{FollowerId, Lineage, Role},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    pub source: Point,
    pub received: usize,
    pub applied: usize,
    pub progress: Progress,
}

pub fn encode_primary(status: &PrimaryStatus) -> Vec<u8> {
    codec::seal(&format!(
        "RW-PRIMARY-STATUS-v1\n{}\n{}\n{}\n{}\n",
        codec::point_fields(&status.head),
        codec::point_fields(&status.base),
        codec::hex(&status.lineage.encode()),
        u8::from(status.fenced)
    ))
}

pub fn decode_primary(bytes: &[u8]) -> Result<PrimaryStatus> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-PRIMARY-STATUS-v1")?;
    let head = codec::tuple_point(lines.row()?)?;
    let base = codec::tuple_point(lines.row()?)?;
    let lineage = Lineage::decode(&codec::unhex(lines.take()?)?)?;
    let fenced = match lines.take()? {
        "0" => false,
        "1" => true,
        _ => return Err(Error::Corrupt("invalid fenced flag".into())),
    };
    lines.finish()?;
    head.require_timeline(&base.timeline)?;
    if base != lineage.base() || head.lsn < base.lsn {
        return Err(Error::Corrupt(
            "source status has inconsistent lineage".into(),
        ));
    }
    Ok(PrimaryStatus {
        head,
        base,
        lineage,
        fenced,
    })
}

pub fn encode_progress(progress: &Progress) -> Vec<u8> {
    codec::seal(&format!(
        "RW-PROGRESS-v1\n{}\n{}\n{}\n{}\n{}\n{}\n",
        progress.follower,
        codec::point_fields(&progress.base),
        codec::point_fields(&progress.durable),
        codec::point_fields(&progress.applied),
        progress.last_applied_ms,
        codec::hex(&progress.role.encode())
    ))
}

pub fn decode_progress(bytes: &[u8]) -> Result<Progress> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-PROGRESS-v1")?;
    let follower = FollowerId::new(lines.take()?)?;
    let base = codec::tuple_point(lines.row()?)?;
    let durable = codec::tuple_point(lines.row()?)?;
    let applied = codec::tuple_point(lines.row()?)?;
    let last_applied_ms = codec::number(lines.take()?, "apply clock")?;
    let role = Role::decode(&codec::unhex(lines.take()?)?)?;
    lines.finish()?;
    durable.require_timeline(&base.timeline)?;
    applied.require_timeline(&base.timeline)?;
    if !(base.lsn <= applied.lsn && applied.lsn <= durable.lsn) {
        return Err(Error::Corrupt("invalid progress frontier order".into()));
    }
    if (base.lsn == applied.lsn && base != applied)
        || (applied.lsn == durable.lsn && applied != durable)
    {
        return Err(Error::Corrupt(
            "equal replica frontiers disagree on their chain".into(),
        ));
    }
    if let Role::Primary(grant) = &role
        && (grant.anchor != applied || grant.anchor != durable || grant.follower != follower)
    {
        return Err(Error::Corrupt(
            "progress role does not match follower anchor".into(),
        ));
    }
    Ok(Progress {
        follower,
        base,
        durable,
        applied,
        last_applied_ms,
        role,
    })
}

impl SyncReport {
    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-SYNC-v1\n{}\n{}\t{}\n{}\n",
            codec::point_fields(&self.source),
            self.received,
            self.applied,
            codec::hex(&encode_progress(&self.progress))
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-SYNC-v1")?;
        let source = codec::tuple_point(lines.row()?)?;
        let [received, applied] = lines.row()?;
        let progress = decode_progress(&codec::unhex(lines.take()?)?)?;
        lines.finish()?;
        source.require_timeline(&progress.durable.timeline)?;
        if source.lsn < progress.durable.lsn
            || (source.lsn == progress.durable.lsn && source != progress.durable)
        {
            return Err(Error::Corrupt(
                "sync report disagrees with its source cutoff".into(),
            ));
        }
        Ok(Self {
            source,
            progress,
            received: codec::number(received, "received count")?,
            applied: codec::number(applied, "applied count")?,
        })
    }
}

pub fn encode_window(source: &Point, through: Lsn, entries: usize) -> Vec<u8> {
    codec::seal(&format!(
        "RW-WINDOW-REPLY-v1\n{}\n{through}\t{entries}\n",
        codec::point_fields(source)
    ))
}

pub fn decode_window(bytes: &[u8]) -> Result<(Point, Lsn, usize)> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-WINDOW-REPLY-v1")?;
    let source = codec::tuple_point(lines.row()?)?;
    let [through, entries] = lines.row()?;
    lines.finish()?;
    Ok((
        source,
        codec::number(through, "through")?,
        codec::number(entries, "entries")?,
    ))
}

pub fn encode_point(point: &Point) -> Vec<u8> {
    codec::seal(&format!("RW-POINT-v1\n{}\n", codec::point_fields(point)))
}

pub fn decode_point(bytes: &[u8]) -> Result<Point> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-POINT-v1")?;
    let point = codec::tuple_point(lines.row()?)?;
    lines.finish()?;
    Ok(point)
}

pub fn encode_batch_operations(operations: &[model::Mutation]) -> String {
    format!(
        "{}\n{}",
        operations.len(),
        operations
            .iter()
            .map(model::Mutation::encode)
            .collect::<String>()
    )
}

pub fn encode_commit_request_details(
    id: &RequestId,
    required: usize,
    mode: AckMode,
    operations: &[model::Mutation],
) -> String {
    format!(
        "{id}\n{required}\t{}\n{}",
        mode.as_str(),
        encode_batch_operations(operations)
    )
}
