mod args;
mod output;

use crate::command::{
    args::{Args, FileOrCount},
    output::*,
};
use replicaweir::{
    Error, Result, codec, disk,
    fault::Stage,
    inspect,
    model::{Mutation, TimelineId},
    primary::{
        Primary,
        ack::Ack,
        commit::{AckMode, CommitState, RequestId},
    },
    seed,
    standby::Standby,
    timeline::{self, FollowerId, Handoff},
    transport::{self, Client, WindowConfig},
};
use std::{
    fs::File,
    io::{self, BufReader, Write},
    net::TcpListener,
    path::Path,
    time::Duration,
};

const HELP: &str = "ReplicaWeir v1 local database replication

  init-primary ROOT TIMELINE
  serve-primary ROOT ADDRESS [drop-ack-reply-once]
  serve-standby ROOT ADDRESS
  commit ADDRESS (put KEY_HEX VALUE_HEX | delete KEY_HEX)...
  commit ADDRESS --request-id ID --require N [--mode durable|applied] [--wait] [--timeout-ms MS] [--poll-ms MS] (put ... | delete ...)...
  durable-commit ADDRESS REQUEST_ID [REQUIRED] [MODE] (put KEY_HEX VALUE_HEX | delete KEY_HEX)... [--wait] [--timeout-ms MS] [--poll-ms MS]
    (aliases: commit-durable, quorum-commit, commit-quorum, durable-write, reliable-commit)
  commit-status ADDRESS REQUEST_ID
    (aliases: commit-query, commit-result, durable-status, durable-query, quorum-status, commit-state, pending-commit)
  commit-list ADDRESS
    (aliases: commit-states, list-commits, pending-commits)
  commit-wait ADDRESS REQUEST_ID [TIMEOUT_MS] [POLL_MS]
    (aliases: wait-commit, wait-durable, commit-await)
  record-ack ADDRESS FOLLOWER DURABLE_TIMELINE DURABLE_LSN DURABLE_CHAIN APPLIED_TIMELINE APPLIED_LSN APPLIED_CHAIN
  primary-status ADDRESS
  standby-status ADDRESS
  source-ack ADDRESS FOLLOWER
  read ADDRESS [latest | at TIMELINE LSN] [all | key HEX | range LOWER UPPER LIMIT]
  export-seed ADDRESS PACKAGE [CHUNK_ROWS]
  seed-check PACKAGE
  init-standby ROOT FOLLOWER PACKAGE
  window-write FILE ENTRIES
  window-read FILE
  window ADDRESS TIMELINE LSN CHAIN THROUGH ENTRIES
  window-disk ROOT TIMELINE LSN CHAIN THROUGH ENTRIES
  sync STANDBY_ADDRESS PRIMARY_ADDRESS ENTRIES_OR_CONFIG APPLY_LIMIT
  apply STANDBY_ADDRESS LIMIT
  pull-disk ROOT PRIMARY_ADDRESS ENTRIES_OR_CONFIG APPLY_LIMIT [FAULT_STAGE]
  apply-disk ROOT LIMIT [FAULT_STAGE]
  read-disk KIND ROOT [latest | at TIMELINE LSN] [all | key HEX | range LOWER UPPER LIMIT]
  lag PRIMARY_ADDRESS STANDBY_ADDRESS
  follow STANDBY_ADDRESS PRIMARY_ADDRESS ENTRIES_OR_CONFIG APPLY_LIMIT ROUNDS PAUSE_MS
  compare-live PRIMARY_ADDRESS STANDBY_ADDRESS [PAGE_ROWS]
  compare PRIMARY_ROOT STANDBY_ROOT [LSN]
  verify-archive KIND ROOT [AFTER_LSN THROUGH_LSN]
  audit-reads KIND ROOT HISTORY_QUERY_FILE
  audit-samples PRIMARY_ROOT LATENCY_FILE
  fence PRIMARY_ADDRESS FOLLOWER CHILD TIMELINE LSN CHAIN HANDOFF_FILE
  promote STANDBY_ROOT OLD_PRIMARY_ADDRESS HANDOFF_FILE [FAULT_STAGE]
  role STANDBY_ROOT
";

pub fn dispatch(values: &[String]) -> Result<()> {
    let mut args = Args::new(values);
    let command = args.optional().unwrap_or("help");
    let out = match command {
        "help" | "--help" | "-h" => {
            args.finish()?;
            print!("{HELP}");
            return Ok(());
        }
        "init-primary" => {
            let root = args.path("root")?;
            let timeline = TimelineId::new(args.take("timeline")?)?;
            args.finish()?;
            Primary::create(root, timeline.clone())?;
            format!("created={} timeline={timeline}", root.display())
        }
        "serve-primary" => {
            let root = args.path("root")?;
            let address = args.address()?;
            let drop_reply = match args.optional() {
                None => false,
                Some("drop-ack-reply-once") => true,
                Some(_) => return Err(Error::Invalid("expected drop-ack-reply-once".into())),
            };
            args.finish()?;
            let primary = Primary::open(&timeline::primary_path(root)?)?;
            let listener = TcpListener::bind(address)?;
            ready("primary", &listener)?;
            return transport::serve_primary(listener, primary, drop_reply);
        }
        "serve-standby" => {
            let root = args.path("root")?;
            let address = args.address()?;
            args.finish()?;
            let standby = Standby::open(root)?;
            let listener = TcpListener::bind(address)?;
            ready("standby", &listener)?;
            return transport::serve_standby(listener, standby);
        }
        "commit" => {
            let client = args.client()?;
            let tail = parse_durable_tail(&args.rest())?;
            args.finish()?;
            if tail.durable_requested() {
                run_durable_commit(client, &tail)?
            } else {
                if tail.operations.is_empty() {
                    return Err(Error::Invalid(
                        "commit requires at least one put or delete operation".into(),
                    ));
                }
                batch(&client.commit(&tail.operations)?)
            }
        }
        "durable-commit" | "commit-durable" | "quorum-commit" | "commit-quorum"
        | "durable-write" | "reliable-commit" | "commit-reliable" => {
            let client = args.client()?;
            let tail = parse_durable_tail(&args.rest())?;
            args.finish()?;
            run_durable_commit(client, &tail)?
        }
        "commit-status"
        | "commit-query"
        | "commit-result"
        | "commit-receipt"
        | "durable-status"
        | "durable-query"
        | "durable-commit-status"
        | "quorum-status"
        | "quorum-query"
        | "commit-state"
        | "pending-commit" => {
            let client = args.client()?;
            let id = RequestId::new(parse_request_id_tail(&args.rest())?)?;
            args.finish()?;
            commit_status(&client.commit_status(&id)?)
        }
        "commit-list" | "commit-states" | "list-commits" | "pending-commits" => {
            let client = args.client()?;
            args.finish()?;
            let statuses = client.commit_list()?;
            if statuses.is_empty() {
                "count=0".to_string()
            } else {
                let lines = statuses
                    .iter()
                    .map(commit_status)
                    .collect::<Vec<_>>()
                    .join("\n");
                format!("count={}\n{lines}", statuses.len())
            }
        }
        "commit-wait" | "wait-commit" | "wait-durable" | "durable-wait" | "commit-await" => {
            let client = args.client()?;
            let wait = parse_wait_tail(&args.rest())?;
            args.finish()?;
            let id = RequestId::new(&wait.id)?;
            let status = client.wait_commit(
                &id,
                Duration::from_millis(wait.timeout_ms),
                Duration::from_millis(wait.poll_ms),
            )?;
            commit_status(&status)
        }
        "record-ack" | "send-ack" | "ack-send" => {
            let client = args.client()?;
            let follower = FollowerId::new(args.take("follower")?)?;
            let durable = args.point()?;
            let applied = args.point()?;
            args.finish()?;
            let record = Ack {
                follower,
                durable,
                applied,
            };
            ack(&client.acknowledge(&record)?)
        }
        "primary-status" => {
            let client = args.client()?;
            args.finish()?;
            primary(&client.primary_status()?)
        }
        "standby-status" => {
            let client = args.client()?;
            args.finish()?;
            progress(&client.standby_status()?)
        }
        "source-ack" => {
            let client = args.client()?;
            let follower = FollowerId::new(args.take("follower")?)?;
            args.finish()?;
            ack(&client.ack_status(&follower)?)
        }
        "read" => {
            let client = args.client()?;
            let query = args.query()?;
            args.finish()?;
            read(&client.read(&query)?)
        }
        "export-seed" => {
            let client = args.client()?;
            let path = args.path("new seed package")?;
            let chunks = args
                .optional_number("chunk rows")?
                .unwrap_or(seed::DEFAULT_CHUNK_ROWS);
            args.finish()?;
            let manifest = client.export_seed(path, chunks)?;
            format!(
                "seed={} point={} rows={} chunks={}",
                path.display(),
                manifest.point,
                manifest.row_count,
                manifest.chunks.len()
            )
        }
        "seed-check" => {
            let path = args.path("seed package")?;
            args.finish()?;
            let report = inspect::seed_report(path)?;
            if !report.complete() {
                println!("{}", inspect::format_seed(&report));
                return Err(Error::Corrupt("seed package is incomplete".into()));
            }
            inspect::format_seed(&report)
        }
        "init-standby" => {
            let root = args.path("new standby root")?;
            let follower = FollowerId::new(args.take("follower")?)?;
            let seed = args.path("seed package")?;
            args.finish()?;
            progress(&Standby::create(root, follower, seed)?)
        }
        "window-write" => {
            let path = args.path("new v1 config")?;
            let credit = WindowConfig::new(args.number("entry credit")?)?;
            args.finish()?;
            credit.write(path)?;
            format!("format=v1 entries={}", credit.entries)
        }
        "window-read" => {
            let path = args.path("v1 config")?;
            args.finish()?;
            let credit = WindowConfig::read(path)?;
            format!("format=v1 entries={}", credit.entries)
        }
        "window" | "window-disk" => {
            let origin = args.take("source address or root")?;
            let after = args.point()?;
            let through = args.number("through")?;
            let credit = WindowConfig::new(args.number("entries")?)?;
            args.finish()?;
            let batches = if command == "window" {
                let client = Client::new(args::parse_address(origin)?)?;
                client.window(&after, through, credit)?.batches
            } else {
                let source = Primary::open(&timeline::primary_path(Path::new(origin))?)?;
                source.window(&after, through, credit.entries)?
            };
            format!(
                "after={after} through={through} entries={}{}",
                batches.len(),
                batches
                    .iter()
                    .map(|record| format!("\n{}", batch(record)))
                    .collect::<String>()
            )
        }
        "sync" => {
            let replica = args.client()?;
            let source = args.address()?;
            let credit = FileOrCount::parse(args.take("window entries or config")?)?;
            let apply_limit = args.number("apply limit")?;
            args.finish()?;
            sync(&replica.sync_standby(source, credit, apply_limit)?)
        }
        "apply" => {
            let replica = args.client()?;
            let limit = args.number("apply limit")?;
            args.finish()?;
            progress(&replica.apply_standby(limit)?)
        }
        "pull-disk" => {
            let root = args.path("standby root")?;
            let source = args.client()?;
            let credit = FileOrCount::parse(args.take("entries or config")?)?;
            let max_apply = args.number("apply limit")?;
            let mut fault = args.fault(&[
                Stage::BeforeSend,
                Stage::AfterReceive,
                Stage::AfterApply,
                Stage::BeforeAck,
                Stage::AfterAck,
            ])?;
            args.finish()?;
            sync(&transport::synchronize(
                source,
                &mut Standby::open(root)?,
                credit,
                max_apply,
                &mut fault,
            )?)
        }
        "apply-disk" => {
            let root = args.path("standby root")?;
            let limit = args.number("apply limit")?;
            let mut fault = args.fault(&[Stage::AfterApply])?;
            args.finish()?;
            let mut standby = Standby::open(root)?;
            let count = standby.apply(limit, &mut fault)?;
            format!("applied_now={count} {}", progress(&standby.progress()))
        }
        "read-disk" => {
            let kind = args.take("primary or standby")?;
            let root = args.path("node root")?;
            let query = args.query()?;
            args.finish()?;
            match kind {
                "primary" => {
                    let node = Primary::open(&timeline::primary_path(root)?)?;
                    read(&query.read_from(node.snapshot(), |lsn| node.snapshot_at(lsn))?)
                }
                "standby" => {
                    let node = Standby::open(root)?;
                    read(&query.read_from(node.snapshot(), |lsn| node.snapshot_at(lsn))?)
                }
                _ => {
                    return Err(Error::Invalid(
                        "read-disk requires primary or standby".into(),
                    ));
                }
            }
        }
        "lag" => {
            let source = args.client()?;
            let replica = args.client()?;
            args.finish()?;
            let lag = inspect::lag(source, replica)?;
            format!(
                "source={} durable={} applied={} receive_lag={} apply_lag={} latency={}",
                lag.source,
                lag.durable,
                lag.applied,
                lag.due_to_receive,
                lag.due_to_apply,
                lag.latest_sample
            )
        }
        "compare" => {
            let source = args.path("primary root")?;
            let replica = args.path("standby root")?;
            let lsn = args.optional_number("compare LSN")?;
            args.finish()?;
            let source = Primary::open(&timeline::primary_path(source)?)?;
            inspect::compare(&source, &Standby::open(replica)?, lsn)?.to_string()
        }
        "compare-live" => {
            let source = args.client()?;
            let replica = args.client()?;
            let rows = args
                .optional_number("page rows")?
                .unwrap_or(inspect::MAX_READ_ROWS);
            args.finish()?;
            inspect::compare_live(source, replica, rows)?.to_string()
        }
        "follow" => {
            let replica = args.client()?;
            let source = args.address()?;
            let credit = FileOrCount::parse(args.take("entries or config")?)?;
            let apply = args.number("apply limit")?;
            let rounds = args.number("maximum rounds")?;
            let pause = Duration::from_millis(args.number("pause milliseconds")?);
            args.finish()?;
            let report = transport::follow(
                source,
                replica,
                transport::FollowOptions::new(rounds, apply, pause, credit)?,
                |event| match event {
                    transport::FollowEvent::Advanced(report) => println!("{}", sync(&report)),
                    transport::FollowEvent::Retry { round, message } => {
                        eprintln!("round={round} retry={message}")
                    }
                },
            )?;
            if !report.reached {
                return Err(Error::Scope(format!(
                    "follow exhausted {} rounds at {} before {}",
                    report.rounds, report.final_progress.applied, report.target
                )));
            }
            format!(
                "target={} reached={} rounds={} retries={} remaining={}",
                report.target,
                report.reached,
                report.rounds,
                report.transient_errors,
                transport::remaining(report.target.lsn, &report.final_progress)
            )
        }
        "verify-archive" => {
            let kind = archive_kind(args.take("primary or standby")?)?;
            let root = args.path("node root")?;
            let bounds = args
                .optional_number("first LSN")?
                .map(|from| Ok::<_, Error>((from, args.number("last LSN")?)))
                .transpose()?;
            args.finish()?;
            inspect::verify_archive(kind, root, bounds)?.to_string()
        }
        "audit-reads" => {
            let kind = archive_kind(args.take("primary or standby")?)?;
            let root = args.path("node root")?;
            let file = args.path("history query file")?;
            args.finish()?;
            let history = inspect::load_history_queries(file)?;
            inspect::audit_history(kind, root, &history)?.to_string()
        }
        "audit-samples" => {
            let root = args.path("primary root")?;
            let file = args.path("latency samples file")?;
            args.finish()?;
            let node = Primary::open(&timeline::primary_path(root)?)?;
            let samples = inspect::parse_samples(&mut BufReader::new(File::open(file)?))?;
            let attribution = inspect::attribute(&node, samples)?;
            let records = attribution
                .iter()
                .map(|sample| format!("\n{sample}"))
                .collect::<String>();
            format!("samples={}{records}", attribution.len())
        }
        "fence" => {
            let source = args.client()?;
            let replica = FollowerId::new(args.take("follower")?)?;
            let child = TimelineId::new(args.take("child timeline")?)?;
            let anchor = args.point()?;
            let output = args.path("handoff output")?;
            args.finish()?;
            let expected = Handoff::new(anchor, replica, child)?;
            if let Some(data) = disk::read_optional(output, 2048)?
                && Handoff::decode(&data)? != expected
            {
                return Err(Error::Conflict(
                    "handoff output already holds a different grant".into(),
                ));
            }
            let grant = source.fence(&expected)?;
            if !output.exists() {
                disk::publish(output, &grant.encode())?;
            }
            handoff(&grant)
        }
        "promote" => {
            let root = args.path("standby root")?;
            let source = args.client()?;
            let file = args.path("handoff file")?;
            let mut fault =
                args.fault(&[Stage::AfterIntent, Stage::AfterPrimary, Stage::AfterRole])?;
            args.finish()?;
            let grant = Handoff::decode(&disk::read(file, 2048)?)?;
            let mut node = Standby::open(root)?;
            transport::promote(source, &mut node, &grant, &mut fault)?;
            handoff(&grant)
        }
        "role" => {
            let root = args.path("standby root")?;
            args.finish()?;
            role(&timeline::role(root)?)
        }
        _ => {
            return Err(Error::Invalid(format!(
                "unknown command {command:?}; use help"
            )));
        }
    };
    println!("{out}");
    Ok(())
}

fn ready(kind: &str, listener: &TcpListener) -> Result<()> {
    let mut output = io::stdout().lock();
    writeln!(output, "ready {kind} {}", listener.local_addr()?)?;
    output.flush()?;
    Ok(())
}

fn archive_kind(kind: &str) -> Result<inspect::ArchiveKind> {
    match kind {
        "primary" => Ok(inspect::ArchiveKind::Primary),
        "standby" => Ok(inspect::ArchiveKind::Standby),
        _ => Err(Error::Invalid(
            "archive kind must be primary or standby".into(),
        )),
    }
}

/// Parsed tail of a commit command, accepting both the house-style positional
/// grammar (`ID REQUIRED MODE put ...`) and `--flag value` options in any
/// order.
#[derive(Debug)]
struct DurableTail {
    request_id: Option<String>,
    required: Option<usize>,
    mode: Option<AckMode>,
    mode_explicit: bool,
    wait: bool,
    timeout_ms: u64,
    poll_ms: u64,
    operations: Vec<Mutation>,
}

impl DurableTail {
    /// The plain async `commit` grammar carries no durable options at all.
    fn durable_requested(&self) -> bool {
        self.request_id.is_some() || self.required.is_some() || self.mode_explicit || self.wait
    }
}

impl Default for DurableTail {
    fn default() -> Self {
        Self {
            request_id: None,
            required: None,
            mode: None,
            mode_explicit: false,
            wait: false,
            timeout_ms: 10_000,
            poll_ms: 50,
            operations: Vec::new(),
        }
    }
}

fn parse_durable_tail(tokens: &[&str]) -> Result<DurableTail> {
    let mut tail = DurableTail::default();
    let mut header: Vec<&str> = Vec::new();
    let mut in_operations = false;
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        if let Some((flag, value)) = token.split_once('=') {
            i += 1;
            apply_durable_flag(flag, Some(value), &mut tail)?;
            continue;
        }
        match token {
            "--wait" | "-w" | "--wait-quorum" | "--synchronous" => {
                tail.wait = true;
                i += 1;
            }
            "--request-id" | "--request" | "--id" | "--commit-id" | "--required" | "--require"
            | "--acks" | "--ack-count" | "--quorum" | "--count" | "--need" | "-n" | "--mode"
            | "-m" | "--timeout-ms" | "--timeout" | "-t" | "--poll-ms" | "--poll"
            | "--interval-ms" => {
                let raw = tokens
                    .get(i + 1)
                    .ok_or_else(|| Error::Invalid(format!("missing value for option {token}")))?;
                i += 2;
                apply_durable_flag(token, Some(raw), &mut tail)?;
            }
            "put" | "delete" => {
                in_operations = true;
                if tail.operations.len() >= replicaweir::model::MAX_OPS {
                    return Err(Error::Invalid("too many operations".into()));
                }
                if token == "put" {
                    let key = codec::unhex(
                        tokens
                            .get(i + 1)
                            .ok_or_else(|| Error::Invalid("missing hex key for put".into()))?,
                    )?;
                    let value = codec::unhex(
                        tokens
                            .get(i + 2)
                            .ok_or_else(|| Error::Invalid("missing hex value for put".into()))?,
                    )?;
                    tail.operations.push(Mutation::Put(key, value));
                    i += 3;
                } else {
                    let key = codec::unhex(
                        tokens
                            .get(i + 1)
                            .ok_or_else(|| Error::Invalid("missing hex key for delete".into()))?,
                    )?;
                    tail.operations.push(Mutation::Delete(key));
                    i += 2;
                }
            }
            other => {
                if in_operations {
                    return Err(Error::Invalid(format!(
                        "unexpected argument {other:?} while parsing mutations"
                    )));
                }
                header.push(other);
                i += 1;
            }
        }
    }

    // Positional header before the first mutation keyword. The first bare
    // token is the request id; the remaining tokens are classified by shape
    // (a decimal count vs. a mode word), so `ID 2 durable` and `ID durable 2`
    // both parse.
    let mut positional = header.into_iter();
    if tail.request_id.is_none() {
        if let Some(value) = positional.next() {
            tail.request_id = Some(value.to_string());
        }
    }
    for value in positional {
        if tail.required.is_none() && codec::number::<usize>(value, "required").is_ok() {
            tail.required = Some(parse_cli_number(value, "required acknowledgements")?);
        } else if tail.mode.is_none() {
            tail.mode = Some(AckMode::parse(value)?);
            tail.mode_explicit = true;
        } else {
            return Err(Error::Invalid(
                "unexpected extra positional arguments; usage: DURABLE-COMMIT ID [REQUIRED] [MODE] (put|delete)...".into(),
            ));
        }
    }
    if tail.mode.is_none() {
        tail.mode = Some(AckMode::Durable);
    }
    Ok(tail)
}

fn apply_durable_flag(flag: &str, value: Option<&str>, tail: &mut DurableTail) -> Result<()> {
    let value = value.ok_or_else(|| Error::Invalid(format!("option {flag} requires a value")))?;
    match flag {
        "--wait" | "-w" | "--wait-quorum" | "--synchronous" => tail.wait = true,
        "--request-id" | "--request" | "--id" | "--commit-id" => {
            tail.request_id = Some(value.to_string());
        }
        "--required" | "--require" | "--acks" | "--ack-count" | "--quorum" | "--count"
        | "--need" | "-n" => {
            tail.required = Some(parse_cli_number(value, "required acknowledgements")?);
        }
        "--mode" | "-m" => {
            tail.mode = Some(AckMode::parse(value)?);
            tail.mode_explicit = true;
        }
        "--timeout-ms" | "--timeout" | "-t" => {
            tail.timeout_ms = parse_cli_number(value, "timeout milliseconds")?;
        }
        "--poll-ms" | "--poll" | "--interval-ms" => {
            tail.poll_ms = parse_cli_number(value, "poll interval milliseconds")?;
        }
        _ => return Err(Error::Invalid(format!("unknown option {flag:?}"))),
    }
    Ok(())
}

fn parse_request_id_tail(tokens: &[&str]) -> Result<String> {
    let mut positional = None;
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        if let Some((flag, value)) = token.split_once('=') {
            if matches!(flag, "--request-id" | "--request" | "--id" | "--commit-id") {
                return Ok(value.to_string());
            }
            return Err(Error::Invalid(format!("unknown option {flag:?}")));
        }
        match token {
            "--request-id" | "--request" | "--id" | "--commit-id" => {
                let value = tokens
                    .get(i + 1)
                    .ok_or_else(|| Error::Invalid(format!("missing value for option {token}")))?;
                return Ok(value.to_string());
            }
            other if !other.starts_with('-') => {
                if positional.is_some() {
                    return Err(Error::Invalid(
                        "commit status takes exactly one request id".into(),
                    ));
                }
                positional = Some(other.to_string());
                i += 1;
            }
            other => return Err(Error::Invalid(format!("unexpected argument {other:?}"))),
        }
    }
    positional.ok_or_else(|| Error::Invalid("missing commit request id".into()))
}

#[derive(Debug)]
struct WaitTail {
    id: String,
    timeout_ms: u64,
    poll_ms: u64,
}

fn parse_wait_tail(tokens: &[&str]) -> Result<WaitTail> {
    let mut positionals: Vec<&str> = Vec::new();
    let mut id_flag = None;
    let mut timeout = None;
    let mut poll = None;
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        if let Some((flag, value)) = token.split_once('=') {
            match flag {
                "--timeout-ms" | "--timeout" | "-t" => {
                    timeout = Some(parse_cli_number(value, "timeout milliseconds")?);
                }
                "--poll-ms" | "--poll" | "--interval-ms" => {
                    poll = Some(parse_cli_number(value, "poll interval milliseconds")?);
                }
                "--request-id" | "--request" | "--id" => id_flag = Some(value.to_string()),
                _ => return Err(Error::Invalid(format!("unknown option {flag:?}"))),
            }
            i += 1;
            continue;
        }
        match token {
            "--timeout-ms" | "--timeout" | "-t" => {
                let value = tokens
                    .get(i + 1)
                    .ok_or_else(|| Error::Invalid("missing timeout value".into()))?;
                timeout = Some(parse_cli_number(value, "timeout milliseconds")?);
                i += 2;
            }
            "--poll-ms" | "--poll" | "--interval-ms" => {
                let value = tokens
                    .get(i + 1)
                    .ok_or_else(|| Error::Invalid("missing poll interval value".into()))?;
                poll = Some(parse_cli_number(value, "poll interval milliseconds")?);
                i += 2;
            }
            "--request-id" | "--request" | "--id" => {
                let value = tokens
                    .get(i + 1)
                    .ok_or_else(|| Error::Invalid("missing request id value".into()))?;
                id_flag = Some(value.to_string());
                i += 2;
            }
            other if !other.starts_with('-') => {
                positionals.push(other);
                i += 1;
            }
            other => return Err(Error::Invalid(format!("unexpected argument {other:?}"))),
        }
    }
    let id = id_flag
        .or_else(|| positionals.first().map(|value| (*value).to_string()))
        .ok_or_else(|| Error::Invalid("missing commit request id".into()))?;
    let timeout_ms = match timeout {
        Some(value) => value,
        None => match positionals.get(1) {
            Some(value) => parse_cli_number(value, "timeout milliseconds")?,
            None => 30_000,
        },
    };
    let poll_ms = match poll {
        Some(value) => value,
        None => match positionals.get(2) {
            Some(value) => parse_cli_number(value, "poll interval milliseconds")?,
            None => 50,
        },
    };
    Ok(WaitTail {
        id,
        timeout_ms,
        poll_ms,
    })
}

fn parse_cli_number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T> {
    codec::number(text, name).map_err(|error| Error::Invalid(error.to_string()))
}

fn run_durable_commit(client: Client, tail: &DurableTail) -> Result<String> {
    let id_text = tail
        .request_id
        .as_deref()
        .ok_or_else(|| Error::Invalid("durable commit requires a request id".into()))?;
    let id = RequestId::new(id_text)?;
    let required = tail.required.unwrap_or(1);
    let mode = tail.mode.unwrap_or(AckMode::Durable);
    let outcome = client.commit_durable(&id, required, mode, &tail.operations)?;
    let header = format!(
        "{} replayed={}",
        commit_status(&outcome.status),
        u8::from(outcome.replayed)
    );
    let mut output = format!("{header}\n{}", batch(&outcome.batch));
    if tail.wait {
        let deadline = std::time::Instant::now() + Duration::from_millis(tail.timeout_ms);
        let mut status = outcome.status.clone();
        while status.state != CommitState::Satisfied && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(tail.poll_ms.max(1)));
            status = client.commit_status(&id)?;
        }
        output.push('\n');
        output.push_str(&commit_status(&status));
    }
    Ok(output)
}
