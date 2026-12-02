mod common;

use common::{Fixture, Service, id, ok, path, run};
use replicaweir::{
    Error,
    inspect::{self, Comparison, PageRequest, Query},
    model::{Mutation, Point},
    primary::Primary,
    standby::Standby,
    timeline::{FollowerId, Handoff, Role},
    transport::{self, FollowOptions, WindowConfig},
};
use std::{fs, time::Duration};

fn set(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

#[test]
fn two_services_send_seed_and_keep_read_ahead_of_promotion_separate() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    Primary::create(&primary_path, id("flow")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[set(b"a", b"v1"), set(b"b", b"base")]).unwrap();
    assert_eq!(src.export_seed(&package, 1).unwrap().chunks.len(), 2);
    let follower = FollowerId::new("flow-reader").unwrap();
    Standby::create(&standby_path, follower.clone(), &package).unwrap();
    let read = Service::start("standby", &standby_path, &[]);
    let dst = read.client();
    let second = src
        .commit(&[
            set(b"a", b"v2"),
            Mutation::Delete(b"b".into()),
            set(b"c", b"added"),
        ])
        .unwrap();
    let third = src.commit(&[set(b"d", b"later")]).unwrap();
    let credit = WindowConfig::new(2).unwrap();
    let received = dst.sync_standby(main.address, credit, 0).unwrap();
    assert_eq!(received.progress.pending(), 2);
    let query = Query::exact(None, b"a".into()).unwrap();
    assert_eq!(dst.read(&query).unwrap().get(b"a"), Some(b"v1".as_slice()));
    assert_eq!(src.ack_status(&follower).unwrap().applied.lsn, 1);
    assert!(
        dst.read(&Query::exact(Some((id("flow"), 2)), b"a".into()).unwrap())
            .is_err()
    );
    assert_eq!(inspect::lag(src, dst).unwrap().due_to_apply, 2);
    assert!(matches!(
        inspect::compare_live(src, dst, 1).unwrap(),
        Comparison::Compared {
            changed: 0,
            only_source: 0,
            only_replica: 0,
            ..
        }
    ));

    dst.apply_standby(1).unwrap();
    assert_eq!(dst.read(&query).unwrap().get(b"a"), Some(b"v2".as_slice()));
    assert_eq!(
        dst.read(&Query::exact(None, b"b".into()).unwrap())
            .unwrap()
            .get(b"b"),
        None
    );
    let p = dst
        .page(&PageRequest::new(second.point, None, 1).unwrap())
        .unwrap();
    assert!(p.more);
    assert_eq!(p.data[0].0, b"a");
    assert_eq!(
        src.read(&Query::exact(None, b"d".into()).unwrap())
            .unwrap()
            .point,
        third.point
    );

    drop(read);
    drop(main);
    let persisted = Standby::open(&standby_path).unwrap().progress();
    assert_eq!(persisted.applied.lsn, 2);
    assert_eq!(persisted.durable, third.point);
}

#[test]
fn ack_reply_loss_reconnects_using_the_actual_inbox_and_cumulative_receipt() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let replica = fixture.path("replica");
    let seed = fixture.path("seed");
    Primary::create(&source, id("lost")).unwrap();
    let main = Service::start("primary", &source, &["drop-ack-reply-once"]);
    let src = main.client();
    src.export_seed(&seed, 2).unwrap();
    let follower = FollowerId::new("lost-reader").unwrap();
    Standby::create(&replica, follower.clone(), &seed).unwrap();
    let reader = Service::start("standby", &replica, &[]);
    let expected = src.commit(&[set(b"a", b"final")]).unwrap().point;
    let credit = WindowConfig::new(1).unwrap();
    let options = FollowOptions::new(3, 1, Duration::ZERO, credit).unwrap();
    let mut events = Vec::new();
    let result = transport::follow_with_wait(
        main.address,
        reader.client(),
        options,
        |event| events.push(event),
        |_| panic!("zero pause should not wait"),
    )
    .unwrap();
    assert_eq!(result.target, expected);
    assert_eq!(result.transient_errors, 1);
    assert_eq!(result.rounds, 2);
    assert!(result.reached);
    assert_eq!(result.final_progress.applied, expected);
    assert_eq!(src.ack_status(&follower).unwrap().durable, expected);
    assert!(
        matches!(&events[1], transport::FollowEvent::Advanced(report) if report.received == 0 && report.applied == 0)
    );
    assert_eq!(fs::read_dir(replica.join("inbox")).unwrap().count(), 1);
}

#[test]
fn legal_process_faults_reopen_with_separate_durable_and_applied_positions() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let seed = fixture.path("seed");
    Primary::create(&source, id("fault")).unwrap();
    let server = Service::start("primary", &source, &[]);
    let src = server.client();
    src.commit(&[set(b"a", b"old"), set(b"gone", b"still here")])
        .unwrap();
    src.export_seed(&seed, 1).unwrap();
    let tip = src
        .commit(&[
            set(b"a", b"new"),
            Mutation::Delete(b"gone".into()),
            set(b"c", b"new row"),
        ])
        .unwrap()
        .point;
    let address = server.address.to_string();
    for (stage, durable, applied, has_ack) in [
        ("before-send", 1, 1, false),
        ("after-receive", 2, 1, false),
        ("after-apply", 2, 2, false),
        ("before-ack", 2, 2, false),
        ("after-ack", 2, 2, true),
    ] {
        let replica = fixture.path(stage);
        let follower = FollowerId::new(stage).unwrap();
        Standby::create(&replica, follower.clone(), &seed).unwrap();
        let out = run(&["pull-disk", path(&replica), &address, "1", "1", stage]);
        assert_eq!(
            out.status.code(),
            Some(75),
            "{stage}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let reopen = Standby::open(&replica).unwrap();
        assert_eq!(reopen.progress().durable.lsn, durable);
        assert_eq!(reopen.progress().applied.lsn, applied);
        assert_eq!(
            reopen.snapshot().rows.get(b"gone".as_slice()).is_some(),
            applied == 1
        );
        assert_eq!(
            reopen.snapshot().rows.get(b"c".as_slice()).is_some(),
            applied != 1
        );
        drop(reopen);
        assert_eq!(src.ack_status(&follower).is_ok(), has_ack);
        ok(&["pull-disk", path(&replica), &address, "1", "1"]);
        assert_eq!(src.ack_status(&follower).unwrap().applied, tip);
        let reopened = Standby::open(&replica).unwrap();
        assert_eq!(reopened.progress().applied, tip);
        assert_eq!(
            reopened.snapshot().rows.get(b"a".as_slice()).unwrap(),
            b"new"
        );
        assert_eq!(fs::read_dir(replica.join("inbox")).unwrap().count(), 1);
    }
}

#[test]
fn promotion_fault_recovery_preserves_fencing_and_publishes_one_writer() {
    let fixture = Fixture::new();
    for (stage, ready) in [
        ("after-intent", false),
        ("after-primary", false),
        ("after-role", true),
    ] {
        let main_path = fixture.path(&format!("{stage}-old"));
        let replica_path = fixture.path(&format!("{stage}-new"));
        let seed_path = fixture.path(&format!("{stage}-seed"));
        let receipt = fixture.path(&format!("{stage}.v1"));
        Primary::create(&main_path, id("parent")).unwrap();
        let main = Service::start("primary", &main_path, &[]);
        let src = main.client();
        let base = src.commit(&[set(b"a", b"old")]).unwrap();
        src.export_seed(&seed_path, 1).unwrap();
        let follower = FollowerId::new(stage).unwrap();
        Standby::create(&replica_path, follower.clone(), &seed_path).unwrap();
        let address = main.address.to_string();
        let fake = Handoff::new(base.point.clone(), follower.clone(), id(stage)).unwrap();
        fs::write(&receipt, fake.encode()).unwrap();
        let attempt = run(&["promote", path(&replica_path), &address, path(&receipt)]);
        assert_eq!(attempt.status.code(), Some(1));
        assert!(matches!(
            Standby::open(&replica_path).unwrap().progress().role,
            Role::Standby
        ));
        let actual = src.commit(&[set(b"a", b"fenced-value")]).unwrap().point;
        ok(&["pull-disk", path(&replica_path), &address, "1", "1"]);
        fs::remove_file(&receipt).unwrap();
        let grant = Handoff::new(actual.clone(), follower, id(stage)).unwrap();
        fs::write(&receipt, src.fence(&grant).unwrap().encode()).unwrap();
        assert!(
            matches!(src.commit(&[set(b"a", b"blocked")]), Err(Error::Remote { code, .. }) if code=="conflict")
        );

        let attempt = run(&[
            "promote",
            path(&replica_path),
            &address,
            path(&receipt),
            stage,
        ]);
        assert_eq!(attempt.status.code(), Some(75));
        assert_eq!(
            replicaweir::timeline::primary_path(&replica_path).is_ok(),
            ready
        );
        if !ready && replica_path.join("primary").exists() {
            assert!(Primary::open(&replica_path.join("primary")).is_err());
        }
        ok(&["promote", path(&replica_path), &address, path(&receipt)]);
        let promoted = Service::start("primary", &replica_path, &[]);
        let child = promoted.client();
        assert_eq!(
            child.primary_status().unwrap().lineage.parent,
            Some(actual.clone())
        );
        let after = child.commit(&[set(b"branch", b"new-writer")]).unwrap();
        assert_eq!(after.point.lsn, actual.lsn + 1);
        assert_eq!(after.point.timeline, id(stage));
        assert_eq!(
            child
                .read(&Query::exact(None, b"a".into()).unwrap())
                .unwrap()
                .get(b"a"),
            Some(b"fenced-value".as_slice())
        );
        let foreign = Query::exact(Some((id("parent"), actual.lsn)), b"a".into()).unwrap();
        assert!(child.read(&foreign).is_err());

        drop(promoted);
        drop(main);
        let reopened = Service::start("primary", &main_path, &[]);
        assert!(reopened.client().primary_status().unwrap().fenced);
        assert!(reopened.client().commit(&[set(b"illegal", b"no")]).is_err());
    }
}

#[test]
fn explicit_origin_and_window_cutoff_survive_connection_reopen() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("pages")).unwrap();
    let origin = Point::origin(id("pages"));
    let service = Service::start("primary", &root, &[]);
    let src = service.client();
    let a = src.commit(&[set(b"a", b"1")]).unwrap();
    let b = src.commit(&[set(b"b", b"2")]).unwrap();
    assert_eq!(
        src.window(&origin, 2, WindowConfig::new(1).unwrap())
            .unwrap()
            .batches,
        [a.clone()]
    );
    drop(service);
    let restart = Service::start("primary", &root, &[]);
    assert_eq!(
        restart
            .client()
            .window(&a.point, 2, WindowConfig::new(2).unwrap())
            .unwrap()
            .batches,
        [b]
    );
}

#[test]
fn reclamation_preserves_disconnected_receipts_and_requests_bootstrap() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let seed = fixture.path("seed");
    let live = fixture.path("live");
    let stale = fixture.path("stale");
    Primary::create(&source, id("floor")).unwrap();
    let server = Service::start("primary", &source, &[]);
    let src = server.client();
    for value in [b"1".as_slice(), b"2".as_slice(), b"3".as_slice()] {
        src.commit(&[set(b"a", value)]).unwrap();
    }
    src.export_seed(&seed, 1).unwrap();
    let follower = FollowerId::new("live-reader").unwrap();
    Standby::create(&live, follower.clone(), &seed).unwrap();
    src.admit(&follower).unwrap();
    let reader = Service::start("standby", &live, &[]);
    ok(&[
        "follow",
        &reader.address.to_string(),
        &server.address.to_string(),
        "2",
        "2",
        "5",
        "0",
    ]);
    assert_eq!(src.reclaim().unwrap().floor.lsn, 3);

    // A second managed follower with no receipt counts as the current floor,
    // so admitting it does not move the floor back, and the source can still
    // reclaim up to the reporting reader's point.
    let late = FollowerId::new("late-reader").unwrap();
    Standby::create(&stale, late.clone(), &seed).unwrap();
    src.admit(&late).unwrap();
    src.commit(&[set(b"b", b"x")]).unwrap();
    src.commit(&[set(b"b", b"y")]).unwrap();
    assert_eq!(src.reclaim().unwrap().floor.lsn, 3);
    // The late reader's seed base is the floor, so it continues incrementally.
    ok(&[
        "pull-disk",
        path(&stale),
        &server.address.to_string(),
        "2",
        "2",
    ]);
    assert_eq!(Standby::open(&stale).unwrap().progress().applied.lsn, 5);

    // Bring the live reader to the head again so both readers report 5.
    ok(&[
        "follow",
        &reader.address.to_string(),
        &server.address.to_string(),
        "2",
        "2",
        "5",
        "0",
    ]);
    assert_eq!(src.reclaim().unwrap().floor.lsn, 5);
    let old = fixture.path("old");
    let behind = FollowerId::new("behind-reader").unwrap();
    Standby::create(&old, behind.clone(), &seed).unwrap();
    src.admit(&behind).unwrap();
    let refused = run(&[
        "pull-disk",
        path(&old),
        &server.address.to_string(),
        "2",
        "2",
    ]);
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("rebootstrap"));
    ok(&["rebootstrap-disk", path(&old), &server.address.to_string()]);
    ok(&[
        "pull-disk",
        path(&old),
        &server.address.to_string(),
        "2",
        "2",
    ]);

    drop(reader);
    drop(server);
    // Restart the source: the floor and the disconnected readers' receipts are
    // both remembered, so a late no-receipt follower cannot push it backwards.
    let restarted = Service::start("primary", &source, &[]);
    let src = restarted.client();
    assert_eq!(src.retention().unwrap().floor.lsn, 5);
    src.commit(&[set(b"c", b"z")]).unwrap();
    assert_eq!(src.reclaim().unwrap().floor.lsn, 5);
}
