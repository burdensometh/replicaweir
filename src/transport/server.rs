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
    wait::{self, WaitRead, WaitVerdict},
};
use std::{
    io,
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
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
            Request::ReadWait(wait) => {
                // A primary applies every committed batch synchronously, so the
                // requested floor is already visible. Apply the same timeline
                // rule and serve the query from one snapshot.
                let head = self.primary.status().head;
                if wait.minimum.timeline != head.timeline {
                    return Err(wait::timeline_error(&wait.minimum, &head));
                }
                let result = wait
                    .query
                    .read_from(self.primary.snapshot(), |lsn| self.primary.snapshot_at(lsn))?;
                Response::single("read-wait", result.encode())
            }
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
    fn execute(&mut self, request: Request, applied_cv: &Condvar) -> Result<Response> {
        if self.failed_write {
            return Err(Error::Conflict(
                "replica needs to reopen after a storage error".into(),
            ));
        }
        match request {
            Request::Read(query) => Ok(Response::single(
                "read",
                query
                    .read_from(self.standby.snapshot(), |lsn| self.standby.snapshot_at(lsn))?
                    .encode(),
            )),
            Request::ReadWait(_) => {
                unreachable!("read-wait releases the replica lock while waiting")
            }
            Request::Page(request) => Ok(Response::single(
                "page",
                page(&request, self.standby.snapshot(), |lsn| {
                    self.standby.snapshot_at(lsn)
                })?
                .encode(),
            )),
            Request::StandbyStatus => Ok(Response::single(
                "progress",
                types::encode_progress(&self.standby.progress()),
            )),
            Request::ReplicaApply(limit) => {
                let result = self.standby.apply(limit, &mut Fault::default());
                if matches!(result, Err(Error::Io(_))) {
                    self.failed_write = true;
                }
                result?;
                // Wake every parked read-wait: the applied frontier moved.
                applied_cv.notify_all();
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
                let report = result?;
                // The sync turn may have applied batches even when it also
                // received durable-only ones; recheck waiters either way.
                applied_cv.notify_all();
                Ok(Response::single("sync", report.encode()))
            }
            _ => Err(Error::Invalid("request requires a primary endpoint".into())),
        }
    }

    /// Block until the wait floor is applied, the deadline expires or the
    /// request is found to name another timeline. The replica mutex guard is
    /// released while parked on `applied_cv`, so concurrent apply and read
    /// connections make progress.
    fn wait_read(
        mut guard: MutexGuard<'_, Replica>,
        applied_cv: &Condvar,
        wait: WaitRead,
    ) -> Result<Response> {
        let deadline = Instant::now()
            .checked_add(wait.timeout)
            .unwrap_or_else(Instant::now);
        loop {
            let verdict = evaluate_wait(&guard.standby, &wait.minimum);
            match verdict {
                WaitVerdict::Ready => {
                    // Read rows and the reported point from the one current
                    // applied snapshot.
                    let result = wait.query.read_from(guard.standby.snapshot(), |lsn| {
                        guard.standby.snapshot_at(lsn)
                    })?;
                    return Ok(Response::single("read-wait", result.encode()));
                }
                WaitVerdict::WrongTimeline { requested, current } => {
                    return Err(wait::timeline_error(&requested, &current));
                }
                WaitVerdict::DifferentHistory { requested, current } => {
                    return Err(wait::history_error(&requested, &current));
                }
                WaitVerdict::Waiting => {
                    let now = Instant::now();
                    if now >= deadline {
                        let applied = guard.standby.progress().applied;
                        return Err(wait::timeout_error(&wait.minimum, &applied, wait.timeout));
                    }
                    let remaining = deadline - now;
                    let (next_guard, _) = applied_cv.wait_timeout(guard, remaining).unwrap();
                    guard = next_guard;
                }
            }
        }
    }
}

/// Classify the wait floor against the live standby, verifying chain identity
/// of the floor when the applied frontier has moved past its LSN.
fn evaluate_wait(standby: &Standby, minimum: &crate::model::Point) -> WaitVerdict {
    let progress = standby.progress();
    match wait::verdict(minimum, &progress) {
        WaitVerdict::Ready if progress.applied.lsn > minimum.lsn => {
            match standby.point(minimum.lsn) {
                Ok(recorded) if recorded == minimum => WaitVerdict::Ready,
                Ok(_) | Err(_) => WaitVerdict::DifferentHistory {
                    requested: minimum.clone(),
                    current: progress.applied,
                },
            }
        }
        verdict => verdict,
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
    // The condition variable is independent of the mutex value so a wait can
    // park with the replica guard and other connections can lock, apply and
    // notify.
    let applied_cv = Condvar::new();
    serve(listener, move |request| {
        // Reject role-mismatched operations before locking. A misconfigured
        // sync loop reaching a replica can fail without waiting on its writer.
        if !matches!(
            request,
            Request::Read(_)
                | Request::ReadWait(_)
                | Request::Page(_)
                | Request::StandbyStatus
                | Request::ReplicaApply(_)
                | Request::ReplicaSync { .. }
        ) {
            return Err(Error::Invalid("request requires a primary endpoint".into()));
        }
        let mut guard = replica
            .lock()
            .map_err(|_| Error::Conflict("replica state lock poisoned".into()))?;
        match request {
            Request::ReadWait(wait) => Replica::wait_read(guard, &applied_cv, wait),
            other => guard.execute(other, &applied_cv),
        }
    })
}

fn page(
    request: &PageRequest,
    latest: &crate::model::Snapshot,
    historical: impl FnOnce(u64) -> Result<crate::model::Snapshot>,
) -> Result<Page> {
    latest.point.require_timeline(&request.point().timeline)?;
    if request.point().lsn == latest.point.lsn {
        request.read(latest)
    } else {
        request.read(&historical(request.point().lsn)?)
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
