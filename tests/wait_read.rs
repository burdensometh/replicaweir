mod common;

use common::{Fixture, Service, id, ok, run};
use replicaweir::{
    Error,
    inspect::Query,
    model::{Mutation, Point},
    primary::Primary,
    standby::Standby,
    timeline::FollowerId,
    transport::WindowConfig,
};
use std::{
    thread,
    time::{Duration, Instant},
};

fn set(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

/// Build a primary with one seedable base batch, export a seed at LSN 1 and
/// start a standby service rooted at a fresh directory.
fn setup(timeline_name: &str, follower_name: &str) -> (Fixture, Service, Service, String) {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    let timeline = id(timeline_name);
    Primary::create(&primary_path, timeline).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[set(b"a", b"v1"), set(b"b", b"base")]).unwrap();
    src.export_seed(&package, 1).unwrap();
    Standby::create(
        &standby_path,
        FollowerId::new(follower_name).unwrap(),
        &package,
    )
    .unwrap();
    let reader = Service::start("standby", &standby_path, &[]);
    (fixture, main, reader, timeline_name.to_string())
}

#[test]
fn read_wait_keeps_waiting_through_durable_only_and_returns_snapshot() {
    let (_fixture, main, reader, timeline) = setup("wait-flow", "wait-reader");
    let src = main.client();
    let dst = reader.client();

    // The write the caller wants to read after: LSN 2 on the shared timeline.
    let target = src
        .commit(&[
            set(b"a", b"v2"),
            Mutation::Delete(b"b".into()),
            set(b"c", b"added"),
        ])
        .unwrap();
    let later = src.commit(&[set(b"d", b"later")]).unwrap();
    assert_eq!(target.point.lsn, 2);
    assert_eq!(later.point.lsn, 3);

    // Ship both batches to the inbox but apply zero of them: durable only.
    let report = dst
        .sync_standby(main.address, WindowConfig::new(2).unwrap(), 0)
        .unwrap();
    assert_eq!(report.progress.pending(), 2);
    assert_eq!(report.progress.applied.lsn, 1);
    assert_eq!(report.progress.durable.lsn, 3);

    // Ordinary reads are served from the last applied snapshot while the
    // wait has not started yet.
    let old = dst.read(&Query::exact(None, b"a".into()).unwrap()).unwrap();
    assert_eq!(old.point.lsn, 1);
    assert_eq!(old.get(b"a"), Some(b"v1".as_slice()));

    // Issue the blocking read-wait from another connection/thread.
    let waiter = reader.client();
    let floor = target.point.clone();
    let waiting = thread::spawn(move || {
        waiter.read_wait(
            &floor,
            Duration::from_secs(10),
            Query::exact(None, b"a".into()).unwrap(),
        )
    });

    // Let the waiter park on the condition variable.
    thread::sleep(Duration::from_millis(400));

    // During the wait, status and ordinary reads still work and keep showing
    // the applied frontier (durable-only progress is not visible).
    let status = dst.standby_status().unwrap();
    assert_eq!(status.applied.lsn, 1);
    assert_eq!(status.durable.lsn, 3);
    let during = dst.read(&Query::exact(None, b"a".into()).unwrap()).unwrap();
    assert_eq!(during.point.lsn, 1);
    assert_eq!(during.get(b"a"), Some(b"v1".as_slice()));
    let during_all = dst
        .read(&Query::new(None, None, None, 64).unwrap())
        .unwrap();
    assert_eq!(during_all.rows.len(), 2);

    // A concurrent apply advances exactly the requested batch and wakes the
    // waiter without any polling on its behalf.
    let applied = dst.apply_standby(1).unwrap();
    assert_eq!(applied.applied, target.point);

    let result = waiting.join().unwrap().unwrap();
    // Rows and point come from the same visible snapshot at the reached floor.
    assert_eq!(result.point, target.point);
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.get(b"a"), Some(b"v2".as_slice()));

    // The full snapshot at the reached floor reflects every mutation of the
    // target batch (delete b, add c) in one consistent view.
    let full = dst
        .read(&Query::new(None, None, None, 64).unwrap())
        .unwrap();
    assert_eq!(full.point, target.point);
    assert_eq!(full.get(b"a"), Some(b"v2".as_slice()));
    assert_eq!(full.get(b"b"), None);
    assert_eq!(full.get(b"c"), Some(b"added".as_slice()));

    // The canonical CLI command returns the same point/rows.
    let out = ok(&[
        "read-wait",
        &reader.address.to_string(),
        &timeline,
        "2",
        &target.point.chain.to_string(),
        "2000",
        "latest",
        "key",
        "61",
    ]);
    let first = out.lines().next().unwrap();
    assert!(
        first.starts_with(&format!("point={timeline}:2:")),
        "{first}"
    );
    assert!(out.contains("61\t7632"), "{out}");

    // The `wait-read` alias accepts an omitted `latest` selector too.
    let alias = ok(&[
        "wait-read",
        &reader.address.to_string(),
        &timeline,
        "2",
        &target.point.chain.to_string(),
        "2000",
        "key",
        "63",
    ]);
    assert!(alias.contains("63\t6164646564"), "{alias}");
}

#[test]
fn read_wait_returns_the_actual_snapshot_point_when_apply_overshoots_floor() {
    let (_fixture, main, reader, _timeline) = setup("wait-overshoot", "overshoot-reader");
    let src = main.client();
    let dst = reader.client();
    let target = src.commit(&[set(b"a", b"floor")]).unwrap();
    let ahead = src.commit(&[set(b"e", b"ahead")]).unwrap();
    dst.sync_standby(main.address, WindowConfig::new(2).unwrap(), 0)
        .unwrap();

    let waiter = reader.client();
    let floor = target.point.clone();
    let query = Query::new(None, None, None, 64).unwrap();
    let waiting = thread::spawn(move || waiter.read_wait(&floor, Duration::from_secs(10), &query));
    thread::sleep(Duration::from_millis(300));

    // Apply both pending batches in one turn; the waiter's floor (LSN 2) is
    // exceeded and the returned snapshot is the actual applied tip (LSN 3).
    let progress = dst.apply_standby(10).unwrap();
    assert_eq!(progress.applied, ahead.point);

    let result = waiting.join().unwrap().unwrap();
    assert_eq!(result.point, ahead.point);
    let rows: std::collections::BTreeMap<_, _> = result.rows.into_iter().collect();
    assert_eq!(rows[b"a".as_slice()], b"floor");
    assert_eq!(rows[b"e".as_slice()], b"ahead");
    assert!(rows.contains_key(b"b".as_slice())); // seed row still present
}

#[test]
fn read_wait_deadline_reports_requested_and_current_applied_points() {
    let (_fixture, _main, reader, timeline) = setup("wait-timeout", "timeout-reader");
    let dst = reader.client();
    // Request a point that is never applied: the seed is at LSN 1 and no new
    // batch is even shipped here, so the requested LSN 2 stays out of reach.
    let requested = Point {
        timeline: id(&timeline),
        lsn: 2,
        chain: replicaweir::codec::Digest(0x0123_4567_89ab_cdef),
    };
    let started = Instant::now();
    let error = dst
        .read_wait(
            &requested,
            Duration::from_millis(250),
            Query::exact(None, b"a".into()).unwrap(),
        )
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(150),
        "deadline returned too early: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "deadline took too long: {elapsed:?}"
    );

    let applied = dst.standby_status().unwrap().applied;
    assert_eq!(applied.timeline.to_string(), timeline);
    assert_eq!(applied.lsn, 1);
    match &error {
        Error::Remote { code, message } => {
            assert_eq!(code, "wait-timeout");
            assert!(message.contains("deadline"), "{message}");
        }
        other => panic!("expected a remote wait-timeout error, got {other:?}"),
    }
    let text = error.to_string();
    assert!(
        text.contains(&requested.to_string()),
        "missing requested point: {text}"
    );
    assert!(
        text.contains(&applied.to_string()),
        "missing applied point: {text}"
    );

    // The CLI surfaces the same report on stderr and exits non-zero.
    let output = run(&[
        "read-wait",
        &reader.address.to_string(),
        &timeline,
        "2",
        &requested.chain.to_string(),
        "200",
        "latest",
        "key",
        "61",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("wait-timeout"), "{stderr}");
    assert!(stderr.contains(&requested.to_string()), "{stderr}");
    assert!(stderr.contains(&applied.to_string()), "{stderr}");
}

#[test]
fn read_wait_foreign_timeline_ends_immediately_with_reason() {
    let (_fixture, _main, reader, timeline) = setup("wait-foreign", "foreign-reader");
    let dst = reader.client();
    let foreign = Point::origin(id("another-timeline"));

    let started = Instant::now();
    let error = dst
        .read_wait(
            &foreign,
            Duration::from_secs(10),
            Query::exact(None, b"a".into()).unwrap(),
        )
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "foreign timeline wait should end immediately, took {elapsed:?}"
    );
    match &error {
        Error::Remote { code, message } => {
            assert_eq!(code, "scope");
            assert!(message.contains("another timeline"), "{message}");
        }
        other => panic!("expected a remote scope error, got {other:?}"),
    }
    let text = error.to_string();
    assert!(text.contains("another-timeline"), "{text}");
    assert!(text.contains(&timeline), "{text}");
    assert!(text.contains(&foreign.to_string()), "{text}");

    // A large CLI deadline must not delay the timeline rejection.
    let started = Instant::now();
    let output = run(&[
        "wait-read",
        &reader.address.to_string(),
        "another-timeline",
        "0",
        &foreign.chain.to_string(),
        "10000",
        "latest",
        "all",
    ]);
    let elapsed = started.elapsed();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        elapsed < Duration::from_secs(3),
        "CLI foreign wait took {elapsed:?}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("scope"), "{stderr}");
    assert!(stderr.contains("another timeline"), "{stderr}");
}

#[test]
fn read_wait_satisfies_immediately_when_point_already_applied() {
    let (_fixture, main, reader, _timeline) = setup("wait-ready", "ready-reader");
    let src = main.client();
    let dst = reader.client();
    let target = src.commit(&[set(b"z", b"ready")]).unwrap();
    dst.sync_standby(main.address, WindowConfig::new(1).unwrap(), 1)
        .unwrap();
    let progress = dst.standby_status().unwrap();
    assert_eq!(progress.applied, target.point);

    let started = Instant::now();
    let result = dst
        .read_wait(
            &target.point,
            Duration::from_millis(2000),
            Query::exact(None, b"z".into()).unwrap(),
        )
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(result.point, target.point);
    assert_eq!(result.get(b"z"), Some(b"ready".as_slice()));
}

#[test]
fn read_wait_supports_free_function_and_named_alias_shapes() {
    let (_fixture, main, reader, timeline) = setup("wait-alias", "alias-reader");
    let src = main.client();
    let dst = reader.client();
    let target = src.commit(&[set(b"m", b"alias")]).unwrap();
    dst.sync_standby(main.address, WindowConfig::new(1).unwrap(), 1)
        .unwrap();
    let query = Query::exact(None, b"m".into()).unwrap();

    // Transport free-function shape.
    let via_free =
        replicaweir::transport::read_wait(dst, &target.point, Duration::from_secs(2), &query)
            .unwrap();
    assert_eq!(via_free.point, target.point);
    assert_eq!(via_free.get(b"m"), Some(b"alias".as_slice()));

    // Method alias with an owned point and a bare u64 millisecond deadline.
    let via_alias = dst
        .read_after_write(
            target.point.clone(),
            2000u64,
            Query::exact(None, b"m".into()).unwrap(),
        )
        .unwrap();
    assert_eq!(via_alias.get(b"m"), Some(b"alias".as_slice()));

    // `wait_read` method alias with a Duration and a borrowed point/query.
    let via_wait = dst
        .wait_read(&target.point, Duration::from_millis(2000), &query)
        .unwrap();
    assert_eq!(via_wait.point, target.point);

    // Additional CLI command alias.
    let out = ok(&[
        "read-after-write",
        &reader.address.to_string(),
        &timeline,
        "2",
        &target.point.chain.to_string(),
        "2000",
        "latest",
        "key",
        "6d",
    ]);
    assert!(
        out.lines()
            .next()
            .unwrap()
            .starts_with(&format!("point={timeline}:2:"))
    );
    assert!(out.contains("6d\t616c696173"), "{out}");
}
