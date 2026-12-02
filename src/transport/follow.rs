use super::{Client, SyncReport, WindowConfig};
use crate::{
    Error, Result,
    model::{Lsn, Point},
    standby::Progress,
    timeline::Role,
};
use std::{io, net::SocketAddr, time::Duration};

const MAX_ROUNDS: usize = 10_000;
const MAX_PAUSE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct FollowOptions {
    rounds: usize,
    apply_limit: usize,
    pause: Duration,
    window: WindowConfig,
}

impl FollowOptions {
    pub fn new(
        rounds: usize,
        apply_limit: usize,
        pause: Duration,
        window: WindowConfig,
    ) -> Result<Self> {
        if !(1..=MAX_ROUNDS).contains(&rounds) || pause > MAX_PAUSE || apply_limit == 0 {
            return Err(Error::Invalid(format!(
                "follow needs 1..={MAX_ROUNDS} rounds, a positive apply limit and at most 10s pause"
            )));
        }
        Ok(Self {
            rounds,
            apply_limit,
            pause,
            window,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FollowEvent {
    Advanced(SyncReport),
    Retry { round: usize, message: String },
}

#[derive(Debug, PartialEq, Eq)]
pub struct FollowResult {
    pub target: Point,
    pub final_progress: Progress,
    pub rounds: usize,
    pub transient_errors: usize,
    pub reached: bool,
}

pub fn follow(
    primary_address: SocketAddr,
    replica: Client,
    options: FollowOptions,
    observed: impl FnMut(FollowEvent),
) -> Result<FollowResult> {
    follow_with_wait(
        primary_address,
        replica,
        options,
        observed,
        std::thread::sleep,
    )
}

pub fn follow_with_wait(
    primary_address: SocketAddr,
    replica: Client,
    options: FollowOptions,
    mut observed: impl FnMut(FollowEvent),
    mut wait: impl FnMut(Duration),
) -> Result<FollowResult> {
    let primary = Client::new(primary_address)?;
    let target = primary.primary_status()?.head;
    let mut now = replica.standby_status()?;
    validate_replica(&now, &target)?;
    let mut transient_errors = 0;
    let mut spent = 0;
    let mut reached = reached_target(primary, &target, &now)?;

    if reached {
        // An offline apply may already have reached the target even though
        // the source has not received the final cumulative receipt.
        primary.acknowledge(&now.ack())?;
        return Ok(FollowResult {
            target,
            final_progress: now,
            rounds: spent,
            transient_errors,
            reached,
        });
    }
    for round in 1..=options.rounds {
        spent = round;
        match replica.sync_standby(primary_address, options.window, options.apply_limit) {
            Ok(report) => {
                validate_round(&report, &now, &target)?;
                now = report.progress.clone();
                observed(FollowEvent::Advanced(report));
                reached = reached_target(primary, &target, &now)?;
                if reached {
                    break;
                }
            }
            Err(error) if transport_interrupted(&error) => {
                transient_errors += 1;
                observed(FollowEvent::Retry {
                    round,
                    message: error.to_string(),
                });
                // The write could have succeeded before the reply disappeared.
                // Keep the last verified position; synchronize uses the replica's
                // actual current receipt and retries the cumulative ACK.
            }
            Err(error @ Error::Rebootstrap(_)) => {
                // The replica's cursor is below the source's retained floor.
                // Follow cannot recover silently: the operator must bootstrap.
                return Err(error);
            }
            Err(error) => return Err(error),
        }
        if round < options.rounds && !options.pause.is_zero() {
            wait(options.pause);
        }
    }
    Ok(FollowResult {
        target,
        final_progress: now,
        rounds: spent,
        transient_errors,
        reached,
    })
}

fn validate_replica(progress: &Progress, target: &Point) -> Result<()> {
    progress.applied.require_timeline(&target.timeline)?;
    if !matches!(progress.role, Role::Standby) {
        return Err(Error::Conflict(
            "follow requires a replica in standby role".into(),
        ));
    }
    Ok(())
}

fn validate_round(report: &SyncReport, previous: &Progress, target: &Point) -> Result<()> {
    validate_replica(&report.progress, target)?;
    report.source.require_timeline(&target.timeline)?;
    if report.progress.follower != previous.follower
        || report.progress.base != previous.base
        || moved_backwards(&report.progress.durable, &previous.durable)
        || moved_backwards(&report.progress.applied, &previous.applied)
        || moved_backwards(&report.source, target)
    {
        return Err(Error::Conflict(
            "follow observed a replaced node or a backwards frontier".into(),
        ));
    }
    Ok(())
}

fn moved_backwards(current: &Point, prior: &Point) -> bool {
    current.lsn < prior.lsn || (current.lsn == prior.lsn && current.chain != prior.chain)
}

fn reached_target(source: Client, target: &Point, now: &Progress) -> Result<bool> {
    let source_can_verify = now.applied.lsn >= target.lsn;
    if !source_can_verify {
        return Ok(false);
    }
    if source.point(target.lsn)? != *target || source.point(now.applied.lsn)? != now.applied {
        return Err(Error::Conflict(
            "follow reached an incompatible history".into(),
        ));
    }
    Ok(true)
}

fn transport_interrupted(error: &Error) -> bool {
    match error {
        Error::Io(cause) => matches!(
            cause.kind(),
            io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::UnexpectedEof
                | io::ErrorKind::TimedOut
                | io::ErrorKind::WouldBlock
                | io::ErrorKind::Interrupted
        ),
        Error::Remote { code, .. } => code == "transport",
        _ => false,
    }
}

pub fn remaining(target: Lsn, progress: &Progress) -> Lsn {
    target.saturating_sub(progress.applied.lsn)
}
