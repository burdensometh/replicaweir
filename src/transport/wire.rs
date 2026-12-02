use crate::{
    Error, Result,
    codec::{self, Lines, MAX_FRAME},
    model::{Mutation, Point, TimelineId},
    timeline::FollowerId,
    txn::{SidePoint, SideRecord, TxnId},
};
use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(15);
const MAX_COMMAND: usize = 4 * 1024 * 1024;
const MAX_ENVELOPE: usize = 8192;

pub fn require_loopback(address: SocketAddr) -> Result<SocketAddr> {
    if !address.ip().is_loopback() {
        return Err(Error::Invalid(
            "replication endpoints must use a loopback address".into(),
        ));
    }
    Ok(address)
}

pub fn configure(stream: &TcpStream) -> Result<()> {
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    stream.set_nodelay(true)?;
    Ok(())
}

pub fn connect(address: SocketAddr) -> Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&require_loopback(address)?, TIMEOUT)?;
    configure(&stream)?;
    Ok(stream)
}

pub fn send(output: &mut impl Write, bytes: &[u8]) -> Result<()> {
    if bytes.len() > MAX_FRAME {
        return Err(Error::Invalid("outbound frame exceeds limit".into()));
    }
    output.write_all(&(bytes.len() as u32).to_be_bytes())?;
    output.write_all(bytes)?;
    Ok(())
}

pub fn receive(input: &mut impl Read, max: usize) -> Result<Vec<u8>> {
    let mut header = [0; 4];
    input.read_exact(&mut header)?;
    let size = u32::from_be_bytes(header) as usize;
    if size > MAX_FRAME.min(max) {
        return Err(Error::Invalid(format!(
            "inbound frame {size} exceeds limit {}",
            MAX_FRAME.min(max)
        )));
    }
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

pub struct Reply {
    pub kind: String,
    pub parts: usize,
}

pub fn start_reply(output: &mut impl Write, kind: &str, count: usize) -> Result<()> {
    send(
        output,
        &codec::seal(&format!("RW-REPLY-v1\nok\t{kind}\t{count}\n")),
    )
}

pub fn send_error(output: &mut impl Write, error: &Error) -> Result<()> {
    let mut text = error.to_string();
    while text.len() > 2048 {
        text.pop();
    }
    send(
        output,
        &codec::seal(&format!(
            "RW-REPLY-v1\nerror\t{}\t{}\n",
            error.code(),
            codec::hex(text.as_bytes())
        )),
    )
}

pub fn reply(input: &mut impl Read) -> Result<Reply> {
    let data = receive(input, MAX_ENVELOPE)?;
    let mut lines = Lines::new(&data)?;
    lines.tag("RW-REPLY-v1")?;
    let [status, kind, value] = lines.row()?;
    lines.finish()?;
    match status {
        "ok" => Ok(Reply {
            kind: kind.into(),
            parts: codec::number(value, "reply parts")?,
        }),
        "error" => Err(Error::Remote {
            code: kind.into(),
            message: utf8(value)?,
        }),
        _ => Err(Error::Corrupt("invalid reply status".into())),
    }
}

pub fn one(input: &mut impl Read, expected: &str, max: usize) -> Result<Vec<u8>> {
    let header = reply(input)?;
    if header.kind != expected || header.parts != 1 {
        return Err(Error::Corrupt(format!("expected single {expected} reply")));
    }
    receive(input, max)
}

fn utf8(value: &str) -> Result<String> {
    String::from_utf8(codec::unhex(value)?)
        .map_err(|_| Error::Corrupt("reply text is not UTF-8".into()))
}

pub fn request(output: &mut impl Write, command: &str, details: &str) -> Result<()> {
    send(
        output,
        &codec::seal(&format!("RW-REQUEST-v1\n{command}\n{details}")),
    )
}

pub enum Request {
    PrimaryStatus,
    Commit(Vec<Mutation>),
    Point(u64),
    Batch(u64),
    Window {
        after: Point,
        through: u64,
        credit: usize,
    },
    Ack(crate::primary::ack::Ack),
    AckStatus(FollowerId),
    Seed {
        chunk_rows: usize,
    },
    Fence(crate::timeline::Handoff),
    HandoffStatus,
    Read(crate::inspect::Query),
    Page(crate::inspect::PageRequest),
    StandbyStatus,
    ReplicaSync {
        address: SocketAddr,
        window: usize,
        max_apply: usize,
    },
    ReplicaApply(usize),
    Prepare {
        txid: TxnId,
        operations: Vec<Mutation>,
    },
    CommitTxn(TxnId, Option<crate::codec::Digest>),
    AbortTxn(TxnId, Option<crate::codec::Digest>),
    TxnStatus(TxnId),
    SideWindow(SidePoint),
    ReplicaSide(Vec<SideRecord>),
}

pub fn read_request(input: &mut impl Read) -> Result<Request> {
    use crate::{inspect::Query, primary::ack::Ack, timeline::Handoff};
    let bytes = receive(input, MAX_COMMAND)?;
    let mut lines = Lines::new(&bytes)?;
    lines.tag("RW-REQUEST-v1")?;
    let request = match lines.take()? {
        "primary-status" => Request::PrimaryStatus,
        "commit" => {
            let count: usize = codec::number(lines.take()?, "operation count")?;
            if !(1..=crate::model::MAX_OPS).contains(&count) {
                return Err(Error::Invalid("invalid commit operation count".into()));
            }
            let operations = (0..count)
                .map(|_| Mutation::decode(lines.take()?))
                .collect::<Result<Vec<_>>>()?;
            Request::Commit(operations)
        }
        "point" => Request::Point(codec::number(lines.take()?, "LSN")?),
        "batch" => Request::Batch(codec::number(lines.take()?, "LSN")?),
        "window" => {
            let after = codec::tuple_point(lines.row()?)?;
            let [through, credit] = lines.row()?;
            Request::Window {
                after,
                through: codec::number(through, "end LSN")?,
                credit: codec::number(credit, "window credit")?,
            }
        }
        "ack" => Request::Ack(Ack::decode(&codec::unhex(lines.take()?)?)?),
        "ack-status" => Request::AckStatus(FollowerId::new(lines.take()?)?),
        "seed" => Request::Seed {
            chunk_rows: codec::number(lines.take()?, "chunk rows")?,
        },
        "fence" => Request::Fence(Handoff::decode(&codec::unhex(lines.take()?)?)?),
        "handoff-status" => Request::HandoffStatus,
        "read" => {
            let [timeline, lsn, min, max, limit] = lines.row()?;
            let at = match (timeline, lsn) {
                ("-", "-") => None,
                (t, l) => Some((TimelineId::new(t)?, codec::number(l, "read LSN")?)),
            };
            let lower = if min == "-" {
                None
            } else {
                Some(codec::unhex(min)?)
            };
            let upper = if max == "-" {
                None
            } else {
                Some(codec::unhex(max)?)
            };
            Request::Read(Query::new(
                at,
                lower,
                upper,
                codec::number(limit, "read limit")?,
            )?)
        }
        "page" => Request::Page(crate::inspect::PageRequest::decode(&mut lines)?),
        "standby-status" => Request::StandbyStatus,
        "sync" => {
            let [address, window, max_apply] = lines.row()?;
            Request::ReplicaSync {
                address: require_loopback(
                    address
                        .parse()
                        .map_err(|_| Error::Invalid("invalid source socket address".into()))?,
                )?,
                window: codec::number(window, "window credit")?,
                max_apply: codec::number(max_apply, "apply limit")?,
            }
        }
        "apply" => Request::ReplicaApply(codec::number(lines.take()?, "apply limit")?),
        "prepare" => {
            let txid = TxnId::new(lines.take()?)?;
            let count: usize = codec::number(lines.take()?, "operation count")?;
            if !(1..=crate::model::MAX_OPS).contains(&count) {
                return Err(Error::Invalid("invalid prepare operation count".into()));
            }
            let operations = (0..count)
                .map(|_| Mutation::decode(lines.take()?))
                .collect::<Result<Vec<_>>>()?;
            Request::Prepare { txid, operations }
        }
        "commit-txn" => {
            let txid = TxnId::new(lines.take()?)?;
            let digest = parse_optional_digest(lines.take()?)?;
            Request::CommitTxn(txid, digest)
        }
        "abort-txn" => {
            let txid = TxnId::new(lines.take()?)?;
            let digest = parse_optional_digest(lines.take()?)?;
            Request::AbortTxn(txid, digest)
        }
        "txn-status" => Request::TxnStatus(TxnId::new(lines.take()?)?),
        "side-window" => Request::SideWindow(SidePoint::decode_fields(lines.take()?)?),
        "side-deliver" => {
            let count: usize = codec::number(lines.take()?, "side record count")?;
            if !(1..=crate::txn::MAX_SIDE_WINDOW).contains(&count) {
                return Err(Error::Invalid("invalid side record count".into()));
            }
            let records = (0..count)
                .map(|_| SideRecord::decode(codec::unhex(lines.take()?)?.as_slice()))
                .collect::<Result<Vec<_>>>()?;
            Request::ReplicaSide(records)
        }
        command => return Err(Error::Invalid(format!("unknown request {command:?}"))),
    };
    lines.finish()?;
    Ok(request)
}

fn parse_optional_digest(token: &str) -> Result<Option<crate::codec::Digest>> {
    if token == "-" {
        Ok(None)
    } else {
        Ok(Some(codec::parse_digest(token)?))
    }
}

pub fn is_closed(error: &Error) -> bool {
    matches!(error, Error::Io(cause) if matches!(cause.kind(),
        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof))
}
