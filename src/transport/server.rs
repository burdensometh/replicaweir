use super::{
    Client, WindowConfig, synchronize, types,
    wire::{self, Request},
};
use crate::{
    Error, Result,
    fault::Fault,
    inspect::{Page, PageRequest},
    primary::Primary,
    seed,
    standby::Standby,
};
use std::{
    io,
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

const MAX_CLIENTS: usize = 24;

enum Response {
    Records(&'static str, Vec<Vec<u8>>),
    Seed(crate::model::Snapshot, usize),
    Drop,
}

impl Response {
    fn single(kind: &'static str, value: Vec<u8>) -> Self {
        Self::Records(kind, vec![value])
    }

    fn write(self, stream: &mut TcpStream) -> Result<()> {
        let (kind, records) = match self {
            Self::Records(kind, records) => (kind, records),
            Self::Seed(_, _) => unreachable!("seed response is prepared before writing"),
            Self::Drop => return Ok(()),
        };
        wire::start_reply(stream, kind, records.len())?;
        for record in records {
            wire::send(stream, &record)?;
        }
        Ok(())
    }
}

struct Source {
    primary: Primary,
    drop_ack_reply: bool,
    failed_write: bool,
}

impl Source {
    fn dispatch(&mut self, request: Request) -> Result<Response> {
        if self.failed_write {
            return Err(Error::Conflict(
                "source needs to reopen after a storage error".into(),
            ));
        }
        let is_write = matches!(
            request,
            Request::Commit(_) | Request::Ack(_) | Request::Fence(_)
        );
        let result = self.execute(request);
        if is_write && matches!(result, Err(Error::Io(_))) {
            self.failed_write = true;
        }
        result
    }

    fn execute(&mut self, request: Request) -> Result<Response> {
        let result = match request {
            Request::PrimaryStatus => Response::single(
                "primary-status",
                types::encode_primary(&self.primary.status()),
            ),
            Request::Commit(operations) => {
                Response::single("batch", self.primary.commit(operations)?.encode())
            }
            Request::Point(lsn) => {
                Response::single("point", types::encode_point(self.primary.point(lsn)?))
            }
            Request::Batch(lsn) => Response::single("batch", self.primary.batch(lsn)?.encode()),
            Request::Window {
                after,
                through,
                credit,
            } => {
                let credit = WindowConfig::new(credit)?;
                let status = self.primary.status();
                after.require_timeline(&status.head.timeline)?;
                if after.lsn > through || through > status.head.lsn {
                    return Err(Error::Scope(format!(
                        "requested window is outside source head {}",
                        status.head
                    )));
                }
                let batches = self.primary.window(&after, through, credit.entries)?;
                let header = types::encode_window(&status.head, through, batches.len());
                let records = std::iter::once(header)
                    .chain(batches.iter().map(|batch| batch.encode()))
                    .collect();
                Response::Records("window", records)
            }
            Request::Ack(record) => {
                let record = self.primary.record_ack(record)?;
                if std::mem::take(&mut self.drop_ack_reply) {
                    Response::Drop
                } else {
                    Response::single("ack", record.encode())
                }
            }
            Request::AckStatus(follower) => {
                let record = self
                    .primary
                    .ack(&follower)
                    .ok_or_else(|| Error::Scope(format!("no ACK known for {follower}")))?;
                Response::single("ack", record.encode())
            }
            Request::Seed { chunk_rows } => {
                if !(1..=seed::MAX_CHUNK_ROWS).contains(&chunk_rows) {
                    return Err(Error::Invalid("invalid v1 seed chunk size".into()));
                }
                Response::Seed(self.primary.snapshot().clone(), chunk_rows)
            }
            Request::Fence(grant) => {
                Response::single("handoff", self.primary.fence(grant)?.encode())
            }
            Request::HandoffStatus => {
                let grant = self
                    .primary
                    .handoff()
                    .ok_or_else(|| Error::Conflict("source has no durable handoff".into()))?;
                Response::single("handoff", grant.encode())
            }
            Request::Read(query) => Response::single(
                "read",
                query
                    .read_from(self.primary.snapshot(), |lsn| self.primary.snapshot_at(lsn))?
                    .encode(),
            ),
            Request::Page(request) => Response::single(
                "page",
                page(&request, self.primary.snapshot(), |lsn| {
                    self.primary.snapshot_at(lsn)
                })?
                .encode(),
            ),
            _ => return Err(Error::Invalid("request requires a standby endpoint".into())),
        };
        Ok(result)
    }
}

struct Replica {
    standby: Standby,
    failed_write: bool,
}

impl Replica {
    fn execute(&mut self, request: Request) -> Result<Response> {
        if self.failed_write {
            return Err(Error::Conflict(
                "replica needs to reopen after a storage error".into(),
            ));
        }
        match request {
            Request::Read(query) => {
                self.standby.check_read(&query)?;
                Ok(Response::single(
                    "read",
                    query
                        .read_from(self.standby.snapshot(), |lsn| self.standby.snapshot_at(lsn))?
                        .encode(),
                ))
            }
            Request::Page(request) => {
                self.standby.check_page(&request)?;
                let lower = self.standby.page_lower();
                let upper = self.standby.page_upper();
                Ok(Response::single(
                    "page",
                    page_bounded(
                        &request,
                        self.standby.snapshot(),
                        lower,
                        upper,
                        |lsn| self.standby.snapshot_at(lsn),
                    )?
                    .encode(),
                ))
            }
            Request::StandbyStatus => Ok(Response::single(
                "progress",
                types::encode_progress(&self.standby.progress()),
            )),
            Request::Coverage => Ok(Response::single(
                "coverage",
                self.standby.coverage().encode(),
            )),
            Request::ReplicaApply(limit) => {
                let result = self.standby.apply(limit, &mut Fault::default());
                if matches!(result, Err(Error::Io(_))) {
                    self.failed_write = true;
                }
                result?;
                Ok(Response::single(
                    "progress",
                    types::encode_progress(&self.standby.progress()),
                ))
            }
            Request::ReplicaSync {
                address,
                window,
                max_apply,
            } => {
                let result = synchronize(
                    Client::new(address)?,
                    &mut self.standby,
                    WindowConfig::new(window)?,
                    max_apply,
                    &mut Fault::default(),
                );
                if self.standby.requires_reopen() {
                    self.failed_write = true;
                }
                Ok(Response::single("sync", result?.encode()))
            }
            _ => Err(Error::Invalid("request requires a primary endpoint".into())),
        }
    }
}

pub fn serve_primary(listener: TcpListener, primary: Primary, drop_ack_reply: bool) -> Result<()> {
    let source = Mutex::new(Source {
        primary,
        drop_ack_reply,
        failed_write: false,
    });
    serve(listener, move |request| {
        source
            .lock()
            .map_err(|_| Error::Conflict("source state lock poisoned".into()))?
            .dispatch(request)
    })
}

pub fn serve_standby(listener: TcpListener, standby: Standby) -> Result<()> {
    let replica = Mutex::new(Replica {
        standby,
        failed_write: false,
    });
    serve(listener, move |request| {
        // Reject role-mismatched operations before locking. A misconfigured
        // sync loop reaching a replica can fail without waiting on its writer.
        if !matches!(
            request,
            Request::Read(_)
                | Request::Page(_)
                | Request::StandbyStatus
                | Request::Coverage
                | Request::ReplicaApply(_)
                | Request::ReplicaSync { .. }
        ) {
            return Err(Error::Invalid("request requires a primary endpoint".into()));
        }
        replica
            .lock()
            .map_err(|_| Error::Conflict("replica state lock poisoned".into()))?
            .execute(request)
    })
}

fn page(
    request: &PageRequest,
    latest: &crate::model::Snapshot,
    historical: impl FnOnce(u64) -> Result<crate::model::Snapshot>,
) -> Result<Page> {
    page_bounded(request, latest, None, None, historical)
}

/// Serve a page. The request may carry its own interval (used when scanning a
/// full source through a range-limited reconciliation); the node's own bounds
/// are intersected with it so a standby can never page outside its coverage.
fn page_bounded(
    request: &PageRequest,
    latest: &crate::model::Snapshot,
    node_lower: Option<&[u8]>,
    node_upper: Option<&[u8]>,
    historical: impl FnOnce(u64) -> Result<crate::model::Snapshot>,
) -> Result<Page> {
    let lower = match (request.lower().map(|key| key.as_slice()), node_lower) {
        (Some(request_lower), Some(node_lower)) => {
            Some(if request_lower > node_lower { request_lower } else { node_lower })
        }
        (Some(lower), None) | (None, Some(lower)) => Some(lower),
        (None, None) => None,
    };
    let upper = match (request.upper().map(|key| key.as_slice()), node_upper) {
        (Some(request_upper), Some(node_upper)) => {
            Some(if request_upper < node_upper { request_upper } else { node_upper })
        }
        (Some(upper), None) | (None, Some(upper)) => Some(upper),
        (None, None) => None,
    };
    latest.point.require_timeline(&request.point().timeline)?;
    if request.point().lsn == latest.point.lsn {
        request.read_bounded(latest, lower, upper)
    } else {
        request.read_bounded(&historical(request.point().lsn)?, lower, upper)
    }
}

fn serve(
    listener: TcpListener,
    dispatch: impl Fn(Request) -> Result<Response> + Send + Sync + 'static,
) -> Result<()> {
    wire::require_loopback(listener.local_addr()?)?;
    let dispatch = Arc::new(dispatch);
    let active = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        if active.load(Ordering::Relaxed) >= MAX_CLIENTS {
            drop(stream);
            continue;
        }
        active.fetch_add(1, Ordering::Relaxed);
        let dispatch = Arc::clone(&dispatch);
        let guard = Connection(Arc::clone(&active));
        thread::Builder::new()
            .name("replicaweir-rpc".into())
            .spawn(move || {
                let _guard = guard;
                if let Err(error) = handle(stream, dispatch.as_ref())
                    && !wire::is_closed(&error)
                {
                    eprintln!("connection {}: {error}", error.code());
                }
            })?;
    }
    Ok(())
}

fn handle(mut stream: TcpStream, dispatch: &impl Fn(Request) -> Result<Response>) -> Result<()> {
    wire::configure(&stream)?;
    match wire::read_request(&mut stream).and_then(dispatch) {
        Ok(Response::Seed(snapshot, rows)) => match seed::encode(&snapshot, rows) {
            Ok((manifest, chunks)) => Response::Records(
                "seed",
                std::iter::once(manifest.encode()).chain(chunks).collect(),
            )
            .write(&mut stream),
            Err(error) => wire::send_error(&mut stream, &error),
        },
        Ok(reply) => reply.write(&mut stream),
        Err(error) if wire::is_closed(&error) => Ok(()),
        Err(error) => wire::send_error(&mut stream, &error),
    }
}

struct Connection(Arc<AtomicUsize>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
