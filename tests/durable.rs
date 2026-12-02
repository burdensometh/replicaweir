mod common;

use common::{Fixture, Service, id, ok, run};
use replicaweir::{
    Error, codec,
    fault::Fault,
    model::{Mutation, Point},
    primary::Primary,
    primary::ack::Ack,
    primary::commit::{AckMode, CommitState, DurableCommit, RequestId},
    seed,
    standby::Standby,
    timeline::FollowerId,
    transport::WindowConfig,
};
use std::{process::Stdio, time::Duration};

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

fn token<'a>(line: &'a str, key: &str) -> &'a str {
    find_token(line, key).unwrap_or_else(|| panic!("missing token {key} in {line:?}"))
}

fn find_token<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_whitespace().find_map(|part| {
        part.split_once('=')
            .and_then(|(k, v)| (k == key).then_some(v))
    })
}

fn first_line(output: &str) -> &str {
    output.lines().next().unwrap()
}

#[test]
fn durable_commit_persists_quorum_state_and_is_idempotent() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    let a_root = fixture.path("replica-a");
    let b_root = fixture.path("replica-b");
    let timeline = id("durable-lib");

    Primary::create(&source, timeline.clone()).unwrap();
    let mut main = Primary::open(&source).unwrap();
    let base = main.commit(vec![put(b"b", b"base")]).unwrap();
    assert_eq!(base.point.lsn, 1);
    seed::write(&package, main.snapshot(), 1).unwrap();

    Standby::create(&a_root, FollowerId::new("rep-a").unwrap(), &package).unwrap();
    Standby::create(&b_root, FollowerId::new("rep-b").unwrap(), &package).unwrap();
    let mut replica_a = Standby::open(&a_root).unwrap();
    let mut replica_b = Standby::open(&b_root).unwrap();

    // A new quorum request is committed locally and returns a queryable pending
    // state rather than an error or a rollback.
    let request =
        DurableCommit::new("req-1", 2, AckMode::Durable, vec![put(b"a", b"one")]).unwrap();
    let outcome = main.commit_durable(request).unwrap();
    assert!(!outcome.replayed);
    assert_eq!(outcome.batch.point.lsn, 2);
    assert_eq!(outcome.status.point, outcome.batch.point);
    assert_eq!(outcome.status.state, CommitState::Pending);
    assert_eq!(outcome.status.confirmed, 0);
    assert_eq!(std::fs::read_dir(source.join("wal")).unwrap().count(), 2);
    assert!(source.join("commits/req-1.commit").is_file());
    assert!(
        std::fs::read(source.join("commits/req-1.commit"))
            .unwrap()
            .starts_with(b"RW-COMMIT-v1\n")
    );

    // Resending the original request returns the same batch and never re-runs
    // the write set.
    let retry = main
        .commit_durable(
            DurableCommit::new("req-1", 2, AckMode::Durable, vec![put(b"a", b"one")]).unwrap(),
        )
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.batch.point, outcome.batch.point);
    assert_eq!(retry.batch.operations, outcome.batch.operations);
    assert_eq!(std::fs::read_dir(source.join("wal")).unwrap().count(), 2);

    // Reusing the request id with a different write set is a conflict.
    let conflict = main.commit_durable(
        DurableCommit::new("req-1", 2, AckMode::Durable, vec![put(b"a", b"two")]).unwrap(),
    );
    assert!(matches!(conflict, Err(Error::Conflict(_))));

    // Replica A durably receives the batch but does not apply it. In durable
    // mode its receipt already counts; the same follower repeated over several
    // acks still contributes exactly one vote.
    assert!(replica_a.receive(&outcome.batch).unwrap());
    main.record_ack(replica_a.progress().ack()).unwrap();
    main.record_ack(replica_a.progress().ack()).unwrap();
    let status = main
        .commit_status(&RequestId::new("req-1").unwrap())
        .unwrap();
    assert_eq!(status.state, CommitState::Pending);
    assert_eq!(status.confirmed, 1);
    assert_eq!(status.followers, vec![FollowerId::new("rep-a").unwrap()]);

    // Forged receipts are rejected: wrong timeline, beyond the real head, and
    // a chain that disagrees at a real LSN.
    let target = &outcome.batch.point;
    let wrong_timeline = Ack {
        follower: FollowerId::new("forged").unwrap(),
        durable: Point {
            timeline: id("foreign"),
            lsn: target.lsn,
            chain: target.chain,
        },
        applied: Point {
            timeline: id("foreign"),
            lsn: 1,
            chain: base.point.chain,
        },
    };
    assert!(matches!(
        main.record_ack(wrong_timeline),
        Err(Error::Scope(_)) | Err(Error::Invalid(_))
    ));
    let beyond = Ack {
        follower: FollowerId::new("forged").unwrap(),
        durable: Point {
            timeline: timeline.clone(),
            lsn: 999,
            chain: codec::Digest(0),
        },
        applied: base.point.clone(),
    };
    assert!(matches!(main.record_ack(beyond), Err(Error::Scope(_))));
    let bad_chain = Ack {
        follower: FollowerId::new("rep-a").unwrap(),
        durable: Point {
            timeline: timeline.clone(),
            lsn: target.lsn,
            chain: codec::Digest(0),
        },
        applied: base.point.clone(),
    };
    assert!(matches!(
        main.record_ack(bad_chain),
        Err(Error::Conflict(_))
    ));

    // Replica B receives and applies; two distinct followers now satisfy.
    assert!(replica_b.receive(&outcome.batch).unwrap());
    assert_eq!(replica_b.apply(1, &mut Fault::default()).unwrap(), 1);
    main.record_ack(replica_b.progress().ack()).unwrap();
    let status = main
        .commit_status(&RequestId::new("req-1").unwrap())
        .unwrap();
    assert_eq!(status.state, CommitState::Satisfied);
    assert_eq!(status.confirmed, 2);
    assert_eq!(
        status.followers,
        vec![
            FollowerId::new("rep-a").unwrap(),
            FollowerId::new("rep-b").unwrap()
        ]
    );

    // Applied mode must wait for a real readable point: A receives batch 3 but
    // has not applied it, so an applied requirement stays unmet even though A's
    // durable frontier already reaches it.
    let applied_req = main
        .commit_durable(
            DurableCommit::new(
                "req-applied",
                1,
                AckMode::Applied,
                vec![put(b"c", b"readable")],
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(applied_req.batch.point.lsn, 3);
    replica_a.receive(&applied_req.batch).unwrap();
    main.record_ack(replica_a.progress().ack()).unwrap();
    let status = main
        .commit_status(&RequestId::new("req-applied").unwrap())
        .unwrap();
    assert_eq!(status.mode, AckMode::Applied);
    assert_eq!(status.state, CommitState::Pending);
    assert_eq!(status.confirmed, 0);

    // Applying through the real point advances A's readable frontier and the
    // cumulative applied receipt then satisfies the requirement.
    assert_eq!(replica_a.apply(2, &mut Fault::default()).unwrap(), 2);
    assert_eq!(replica_a.snapshot().rows[b"c".as_slice()], b"readable");
    main.record_ack(replica_a.progress().ack()).unwrap();
    let status = main
        .commit_status(&RequestId::new("req-applied").unwrap())
        .unwrap();
    assert_eq!(status.state, CommitState::Satisfied);
    assert_eq!(status.followers, vec![FollowerId::new("rep-a").unwrap()]);

    // A requirement left unsatisfied across a primary restart is still tracked
    // at its original commit point and can be satisfied afterwards.
    let persist = main
        .commit_durable(
            DurableCommit::new(
                "req-persist",
                1,
                AckMode::Durable,
                vec![put(b"e", b"after-restart")],
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(persist.batch.point.lsn, 4);
    drop(main);

    let mut reopened = Primary::open(&source).unwrap();
    let status = reopened
        .commit_status(&RequestId::new("req-persist").unwrap())
        .unwrap();
    assert_eq!(status.state, CommitState::Pending);
    assert_eq!(status.point, persist.batch.point);
    // Previously satisfied requirements survive the reopen too.
    assert_eq!(
        reopened
            .commit_status(&RequestId::new("req-1").unwrap())
            .unwrap()
            .state,
        CommitState::Satisfied
    );
    // A retry after restart is still idempotent.
    let retry = reopened
        .commit_durable(
            DurableCommit::new("req-1", 2, AckMode::Durable, vec![put(b"a", b"one")]).unwrap(),
        )
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.batch.point, outcome.batch.point);

    replica_a.receive(&persist.batch).unwrap();
    reopened.record_ack(replica_a.progress().ack()).unwrap();
    let status = reopened
        .commit_status(&RequestId::new("req-persist").unwrap())
        .unwrap();
    assert_eq!(status.state, CommitState::Satisfied);
    assert_eq!(status.followers, vec![FollowerId::new("rep-a").unwrap()]);
}

#[test]
fn durable_commit_cli_and_live_services_cover_restart_duplicates_and_wait() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let seed = fixture.path("seed");
    let a_root = fixture.path("replica-a");
    let b_root = fixture.path("replica-b");

    Primary::create(&source, id("dur-cli")).unwrap();
    let primary = Service::start("primary", &source, &[]);
    let src = primary.client();
    src.commit(&[put(b"b", b"base")]).unwrap();
    src.export_seed(&seed, 1).unwrap();
    Standby::create(&a_root, FollowerId::new("rep-a").unwrap(), &seed).unwrap();
    Standby::create(&b_root, FollowerId::new("rep-b").unwrap(), &seed).unwrap();
    let replica_a = Service::start("standby", &a_root, &[]);
    let replica_b = Service::start("standby", &b_root, &[]);
    let a_addr = replica_a.address.to_string();
    let b_addr = replica_b.address.to_string();
    let src_addr = primary.address.to_string();

    // CLI durable commit returns the queryable pending ticket.
    let out = ok(&[
        "durable-commit",
        &src_addr,
        "req-cli",
        "2",
        "durable",
        "put",
        "61",
        "31",
    ]);
    let line = first_line(&out);
    assert_eq!(token(line, "request"), "req-cli");
    assert_eq!(token(line, "required"), "2");
    assert_eq!(token(line, "mode"), "durable");
    assert_eq!(token(line, "state"), "pending");
    assert_eq!(token(line, "confirmed"), "0");
    assert_eq!(token(line, "replayed"), "0");
    let point = token(line, "point");
    assert_eq!(
        point.split(':').take(2).collect::<Vec<_>>(),
        ["dur-cli", "2"]
    );

    // Same request resent through the alias command: identical point, replay.
    let retry = ok(&[
        "commit-durable",
        &src_addr,
        "req-cli",
        "2",
        "durable",
        "put",
        "61",
        "31",
    ]);
    assert_eq!(token(first_line(&retry), "point"), point);
    assert_eq!(token(first_line(&retry), "replayed"), "1");

    // Flag style on the ordinary commit command.
    let flagged = ok(&[
        "commit",
        &src_addr,
        "--request-id",
        "req-flag",
        "--require",
        "1",
        "--mode",
        "durable",
        "put",
        "7a",
        "00",
    ]);
    assert_eq!(token(first_line(&flagged), "state"), "pending");
    assert_eq!(
        token(first_line(&flagged), "point").split(':').nth(1),
        Some("3")
    );

    // A receives only; its cumulative ack is delivered over a fresh client
    // connection twice (duplicate connections must not add a confirmation).
    ok(&["sync", &a_addr, &src_addr, "1", "0"]);
    let ack_a = replica_a.client().standby_status().unwrap().ack();
    src.acknowledge(&ack_a).unwrap();
    src.acknowledge(&ack_a).unwrap();
    let status_out = ok(&["commit-status", &src_addr, "req-cli"]);
    let status_line = first_line(&status_out);
    assert_eq!(token(status_line, "confirmed"), "1");
    assert_eq!(token(status_line, "followers"), "rep-a");
    assert_eq!(token(status_line, "state"), "pending");

    // B receives and applies; the quorum of distinct managed replicas met.
    ok(&["sync", &b_addr, &src_addr, "1", "1"]);
    let status_out = ok(&["commit-query", &src_addr, "req-cli"]);
    let status_line = first_line(&status_out);
    assert_eq!(token(status_line, "state"), "satisfied");
    assert_eq!(token(status_line, "confirmed"), "2");
    assert_eq!(token(status_line, "followers"), "rep-a,rep-b");

    // Applied mode via CLI: receive-only does not satisfy; applying does.
    ok(&[
        "durable-commit",
        &src_addr,
        "req-applied-cli",
        "1",
        "applied",
        "put",
        "63",
        "78",
    ]);
    ok(&["sync", &a_addr, &src_addr, "1", "0"]);
    let pending = ok(&["commit-status", &src_addr, "req-applied-cli"]);
    assert_eq!(token(first_line(&pending), "state"), "pending");
    // A is several apply steps behind (lsn2/3/4); apply up to 3 to reach the
    // real readable point of the applied requirement (lsn4).
    ok(&["sync", &a_addr, &src_addr, "1", "3"]);
    let satisfied = ok(&["commit-status", &src_addr, "req-applied-cli"]);
    assert_eq!(token(first_line(&satisfied), "state"), "satisfied");

    // Restart the primary; the original commit points and receipts are rechecked.
    drop(primary);
    let primary = Service::start("primary", &source, &[]);
    let src2 = primary.client();
    let src2_addr = primary.address.to_string();
    let after_restart = ok(&["commit-status", &src2_addr, "req-cli"]);
    assert_eq!(token(first_line(&after_restart), "state"), "satisfied");
    let persisted = ok(&["commit-status", &src2_addr, "req-applied-cli"]);
    assert_eq!(token(first_line(&persisted), "state"), "satisfied");
    let listing = ok(&["commit-list", &src2_addr]);
    assert!(
        listing
            .lines()
            .any(|l| find_token(l, "request") == Some("req-cli")
                && find_token(l, "state") == Some("satisfied"))
    );

    // A new pending request survives the restart window and is satisfied by a
    // sync against the restarted primary. `commit-wait` blocks until then.
    let wait_req = ok(&[
        "durable-commit",
        &src2_addr,
        "req-wait-cli",
        "1",
        "durable",
        "put",
        "66",
        "7b",
    ]);
    assert_eq!(token(first_line(&wait_req), "state"), "pending");
    let waiter = common::bin()
        .args(["commit-wait", &src2_addr, "req-wait-cli", "5000", "20"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    ok(&["sync", &a_addr, &src2_addr, "2", "1"]);
    let waited = waiter.wait_with_output().unwrap();
    assert!(
        waited.status.success(),
        "commit-wait failed: {}",
        String::from_utf8_lossy(&waited.stderr)
    );
    let waited_text = String::from_utf8(waited.stdout).unwrap();
    assert_eq!(token(first_line(&waited_text), "state"), "satisfied");

    // Unknown requests are reported as queryable errors with exit code 1.
    let missing = run(&["commit-status", &src2_addr, "does-not-exist"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no commit request"));

    // Plain asynchronous commit keeps its original single-line batch output.
    let async_out = ok(&["commit", &src2_addr, "put", "67", "63"]);
    let async_line = first_line(&async_out);
    assert_eq!(token(async_line, "operations"), "1");
    assert!(async_line.contains("previous="));

    // Positional count and mode are accepted in either order, and the extra
    // status aliases resolve to the same query.
    let ordered = ok(&[
        "durable-commit",
        &src2_addr,
        "req-order",
        "durable",
        "1",
        "put",
        "68",
        "30",
    ]);
    assert_eq!(token(first_line(&ordered), "mode"), "durable");
    assert_eq!(token(first_line(&ordered), "required"), "1");
    let via_alias = ok(&["durable-commit-status", &src2_addr, "req-order"]);
    assert_eq!(token(first_line(&via_alias), "request"), "req-order");
    assert_eq!(token(first_line(&via_alias), "state"), "pending");

    drop(replica_a);
    drop(replica_b);
    drop(primary);
    let _ = src;
    let _ = src2;
}

#[test]
fn durable_records_round_trip_and_reject_malformed_quorum() {
    let request = RequestId::new("r-1_2").unwrap();
    let status = replicaweir::primary::commit::CommitStatus {
        request: request.clone(),
        point: Point {
            timeline: id("rt"),
            lsn: 7,
            chain: codec::digest(b"x"),
        },
        required: 3,
        mode: AckMode::Applied,
        state: CommitState::Pending,
        confirmed: 2,
        followers: vec![FollowerId::new("b").unwrap(), FollowerId::new("a").unwrap()],
    };
    let decoded = replicaweir::primary::commit::CommitStatus::decode(&status.encode()).unwrap();
    assert_eq!(decoded, status);

    let (result_status, replayed) =
        replicaweir::primary::commit::CommitStatus::decode_result(&status.encode_result(true))
            .unwrap();
    assert!(replayed);
    assert_eq!(result_status, status);

    let requirement = replicaweir::primary::commit::CommitRequirement {
        request: request.clone(),
        point: status.point.clone(),
        required: 2,
        mode: AckMode::Durable,
        created_ms: 1234,
        ops_digest: codec::Digest(42),
    };
    let decoded_req =
        replicaweir::primary::commit::CommitRequirement::decode(&requirement.encode()).unwrap();
    assert_eq!(decoded_req, requirement);

    assert!(DurableCommit::new("bad", 0, AckMode::Durable, vec![put(b"a", b"b")]).is_err());
    assert!(DurableCommit::new("bad", 2, AckMode::Durable, vec![]).is_err());
    assert!(RequestId::new("").is_err());
    assert!(RequestId::new("bad id!").is_err());
}

#[test]
fn window_config_still_bounds_sync_credit_for_durable_flows() {
    // The durable flow reuses the v1 window credit limits; a zero or oversized
    // credit is rejected by the existing config validation.
    assert!(WindowConfig::new(1).is_ok());
    assert!(WindowConfig::new(15).is_ok());
    assert!(WindowConfig::new(0).is_err());
    assert!(WindowConfig::new(16).is_err());
}
