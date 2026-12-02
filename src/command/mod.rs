mod args;
mod output;

use crate::command::{
    args::{Args, FileOrCount},
    output::*,
};
use replicaweir::{
    Error, Result, codec, disk,
    fault::{Fault, Stage},
    inspect,
    model::{Mutation, TimelineId},
    primary::Primary,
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
  retarget STANDBY_ROOT NEW_PRIMARY_ADDRESS HANDOFF_FILE [FAULT_STAGE]
  retarget STANDBY_ADDRESS NEW_PRIMARY_ADDRESS HANDOFF_FILE
  switch-follow STANDBY_ROOT NEW_PRIMARY_ADDRESS HANDOFF_FILE [FAULT_STAGE]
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
            let mut operations = Vec::new();
            while let Some(operation) = args.optional() {
                if operations.len() == replicaweir::model::MAX_OPS {
                    return Err(Error::Invalid("too many operations".into()));
                }
                let key = codec::unhex(args.take("hex key")?)?;
                let mutation = match operation {
                    "put" => Mutation::Put(key, codec::unhex(args.take("hex value")?)?),
                    "delete" => Mutation::Delete(key),
                    _ => return Err(Error::Invalid(format!("unknown operation {operation}"))),
                };
                operations.push(mutation);
            }
            batch(&client.commit(&operations)?)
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
        "retarget" | "switch-follow" | "refollow" | "reanchor" | "switch" => {
            let tokens = args.remaining().to_vec();
            args.drain();
            args.finish()?;
            match parse_retarget_invocation(&tokens)? {
                RetargetInvocation::Live {
                    standby,
                    new_primary,
                    handoff,
                } => {
                    let grant = Handoff::decode(&disk::read(&handoff, 2048)?)?;
                    let replica = Client::new(standby)?;
                    progress(&replica.retarget_standby(new_primary, &grant)?)
                }
                RetargetInvocation::Offline {
                    root,
                    new_primary,
                    old_source,
                    handoff,
                    fault,
                } => {
                    let grant = Handoff::decode(&disk::read(&handoff, 2048)?)?;
                    let mut node = Standby::open(&root)?;
                    let new_client = Client::new(new_primary)?;
                    let old_client = old_source.map(Client::new).transpose()?;
                    let mut fault = fault.map(Fault::exiting).unwrap_or_default();
                    let outcome = transport::retarget_verified(
                        new_client, old_client, &mut node, &grant, &mut fault,
                    )?;
                    switch(&outcome)
                }
            }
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

fn parse_retarget_stage(token: &str) -> Result<Stage> {
    match token {
        "after-switch-intent" | "after-intent" => Ok(Stage::AfterSwitchIntent),
        "after-switch-base" | "after-primary" => Ok(Stage::AfterSwitchBase),
        "after-switch-commit" | "after-switch" | "after-role" => Ok(Stage::AfterSwitchCommit),
        _ => Err(Error::Invalid(format!(
            "unknown retarget fault stage {token:?}; use after-switch-intent, \
             after-switch-base or after-switch-commit"
        ))),
    }
}

enum RetargetInvocation {
    Offline {
        root: std::path::PathBuf,
        new_primary: std::net::SocketAddr,
        old_source: Option<std::net::SocketAddr>,
        handoff: std::path::PathBuf,
        fault: Option<Stage>,
    },
    Live {
        standby: std::net::SocketAddr,
        new_primary: std::net::SocketAddr,
        handoff: std::path::PathBuf,
    },
}

/// Parse a `retarget` invocation tolerantly: tokens are classified as loopback
/// addresses, fault stages or paths; the handoff file is recognized by its
/// record and the standby root by its `node.v1`. The first token being an
/// address selects the live RPC form; otherwise the offline directory form is
/// used. Canonical positional orders (`ROOT NEW_ADDR HANDOFF [STAGE]`,
/// `STANDBY_ADDR NEW_ADDR HANDOFF`) and the optional trailing old-source
/// address are all accepted.
fn parse_retarget_invocation(tokens: &[String]) -> Result<RetargetInvocation> {
    let mut addresses: Vec<std::net::SocketAddr> = Vec::new();
    let mut paths: Vec<std::path::PathBuf> = Vec::new();
    let mut fault: Option<Stage> = None;
    for token in tokens {
        if let Ok(address) = args::parse_address(token) {
            addresses.push(address);
        } else if let Ok(stage) = parse_retarget_stage(token) {
            if fault.is_some() {
                return Err(Error::Invalid("multiple retarget fault stages".into()));
            }
            fault = Some(stage);
        } else {
            paths.push(std::path::PathBuf::from(token));
        }
    }

    let mut handoff: Option<std::path::PathBuf> = None;
    let mut root: Option<std::path::PathBuf> = None;
    for path in &paths {
        let decodes_handoff = disk::read(path, 2048)
            .map(|data| Handoff::decode(&data).is_ok())
            .unwrap_or(false);
        if decodes_handoff && handoff.is_none() {
            handoff = Some(path.clone());
        } else if path.is_dir() && path.join("node.v1").is_file() && root.is_none() {
            root = Some(path.clone());
        } else if handoff.is_none()
            && path.is_file()
            && path.extension().is_some_and(|ext| ext == "v1")
        {
            handoff = Some(path.clone());
        } else if root.is_none() {
            root = Some(path.clone());
        } else {
            return Err(Error::Invalid(format!(
                "cannot classify retarget argument {}",
                path.display()
            )));
        }
    }
    let handoff = handoff.ok_or_else(|| Error::Invalid("missing handoff file".into()))?;

    if tokens
        .first()
        .is_some_and(|token| args::parse_address(token).is_ok())
    {
        if fault.is_some() || paths.len() != 1 || addresses.len() < 2 {
            return Err(Error::Invalid(
                "live retarget usage: retarget STANDBY_ADDRESS NEW_PRIMARY_ADDRESS HANDOFF_FILE"
                    .into(),
            ));
        }
        return Ok(RetargetInvocation::Live {
            standby: addresses[0],
            new_primary: addresses[1],
            handoff,
        });
    }

    let root = root.ok_or_else(|| Error::Invalid("missing standby root directory".into()))?;
    let new_primary = match addresses.len() {
        0 => return Err(Error::Invalid("missing new primary address".into())),
        1 => addresses[0],
        _ => {
            // Two addresses were supplied (new child primary and old source):
            // identify the child by the lineage published in its status.
            let grant = Handoff::decode(&disk::read(&handoff, 2048)?)?;
            let lineage = grant.lineage()?;
            let mut identified = None;
            for address in &addresses {
                if let Ok(client) = Client::new(*address)
                    && let Ok(status) = client.primary_status()
                    && status.lineage == lineage
                {
                    identified = Some(*address);
                    break;
                }
            }
            identified.ok_or_else(|| {
                Error::Invalid(
                    "neither supplied address publishes the handoff child lineage".into(),
                )
            })?
        }
    };
    let old_source = if addresses.len() >= 2 {
        addresses
            .into_iter()
            .find(|address| *address != new_primary)
    } else {
        None
    };
    Ok(RetargetInvocation::Offline {
        root,
        new_primary,
        old_source,
        handoff,
        fault,
    })
}
