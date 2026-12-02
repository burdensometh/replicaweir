use crate::{
    Error, Result,
    codec::{self, Lines},
    model::{self, Lsn, Point},
    primary::PrimaryStatus,
    standby::Progress,
    timeline::{FollowerId, Lineage, Role},
    txn::{Decision, DecisionKind, Prepare, RegistryEntry, SidePoint, TxnId},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    pub source: Point,
    pub received: usize,
    pub applied: usize,
    pub side_received: usize,
    pub progress: Progress,
}

pub fn encode_primary(status: &PrimaryStatus) -> Vec<u8> {
    codec::seal(&format!(
        "RW-PRIMARY-STATUS-v1\n{}\n{}\n{}\n{}\n{}\n{}\n",
        codec::point_fields(&status.head),
        codec::point_fields(&status.base),
        codec::hex(&status.lineage.encode()),
        u8::from(status.fenced),
        status.side.encode_fields(),
        status.open_prepares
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
    let side = SidePoint::decode_fields(lines.take()?)?;
    let open_prepares = codec::number(lines.take()?, "open prepare count")?;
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
        side,
        open_prepares,
    })
}

pub fn encode_progress(progress: &Progress) -> Vec<u8> {
    codec::seal(&format!(
        "RW-PROGRESS-v1\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
        progress.follower,
        codec::point_fields(&progress.base),
        codec::point_fields(&progress.durable),
        codec::point_fields(&progress.applied),
        progress.side.encode_fields(),
        progress.open_prepares,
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
    let side = SidePoint::decode_fields(lines.take()?)?;
    let open_prepares = codec::number(lines.take()?, "open prepare count")?;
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
        side,
        open_prepares,
        last_applied_ms,
        role,
    })
}

impl SyncReport {
    pub fn encode(&self) -> Vec<u8> {
        codec::seal(&format!(
            "RW-SYNC-v1\n{}\n{}\t{}\n{}\n{}\n",
            codec::point_fields(&self.source),
            self.received,
            self.applied,
            self.side_received,
            codec::hex(&encode_progress(&self.progress))
        ))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-SYNC-v1")?;
        let source = codec::tuple_point(lines.row()?)?;
        let [received, applied] = lines.row()?;
        let side_received = codec::number(lines.take()?, "side received count")?;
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
            side_received,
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
        codec::number(entries, "through entries")?,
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

pub fn encode_prepare(prepare: &Prepare) -> Vec<u8> {
    prepare.encode()
}

pub fn decode_prepare(bytes: &[u8]) -> Result<Prepare> {
    Prepare::decode(bytes)
}

pub fn encode_decision(decision: &Decision) -> Result<Vec<u8>> {
    Ok(decision.encode())
}

pub fn decode_decision(bytes: &[u8]) -> Result<Decision> {
    Decision::decode(bytes)
}

pub fn encode_side_window(head: &SidePoint, entries: usize) -> Vec<u8> {
    codec::seal(&format!(
        "RW-SIDE-WINDOW-v1\n{}\n{entries}\n",
        head.encode_fields()
    ))
}

pub fn decode_side_window(bytes: &[u8]) -> Result<(SidePoint, usize)> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-SIDE-WINDOW-v1")?;
    let head = SidePoint::decode_fields(lines.take()?)?;
    let entries = codec::number(lines.take()?, "side entries")?;
    lines.finish()?;
    Ok((head, entries))
}

pub fn encode_side_ack(added: usize, head: &SidePoint) -> Vec<u8> {
    codec::seal(&format!(
        "RW-SIDE-ACK-v1\n{added}\n{}\n",
        head.encode_fields()
    ))
}

pub fn decode_side_ack(bytes: &[u8]) -> Result<(usize, SidePoint)> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-SIDE-ACK-v1")?;
    let added = codec::number(lines.take()?, "added count")?;
    let head = SidePoint::decode_fields(lines.take()?)?;
    lines.finish()?;
    Ok((added, head))
}

pub fn encode_txn(entry: &RegistryEntry) -> Vec<u8> {
    let state = entry
        .decision
        .as_ref()
        .map_or("open", |decision| match decision.kind {
            DecisionKind::Commit => "committed",
            DecisionKind::Abort => "aborted",
        });
    let decision = entry
        .decision
        .as_ref()
        .map_or("-".to_string(), |decision| codec::hex(&decision.encode()));
    codec::seal(&format!(
        "RW-TXN-v1\n{}\n{state}\n{}\n{decision}\n",
        entry.prepare.txid,
        codec::hex(&entry.prepare.encode())
    ))
}

pub fn decode_txn(bytes: &[u8]) -> Result<(TxnId, Prepare, Option<Decision>)> {
    let mut lines = Lines::new(bytes)?;
    lines.tag("RW-TXN-v1")?;
    let txid = TxnId::new(lines.take()?)?;
    let state = lines.take()?;
    let prepare = Prepare::decode(&codec::unhex(lines.take()?)?)?;
    let decision_text = lines.take()?;
    let decision = if decision_text == "-" {
        if state != "open" {
            return Err(Error::Corrupt("transaction state lacks its decision".into()));
        }
        None
    } else {
        let decision = Decision::decode(&codec::unhex(decision_text)?)?;
        let expected = match decision.kind {
            DecisionKind::Commit => "committed",
            DecisionKind::Abort => "aborted",
        };
        if state != expected {
            return Err(Error::Corrupt("transaction state disagrees with decision".into()));
        }
        Some(decision)
    };
    lines.finish()?;
    Ok((txid, prepare, decision))
}
