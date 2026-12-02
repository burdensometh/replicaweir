mod common;

use common::{Fixture, Service, id, ok, path, run};
use replicaweir::{
    Error,
    inspect::{self, Comparison, PageRequest, Query},
    model::{Mutation, Point},
    primary::Primary,
    seed,
    standby::Standby,
    timeline::{FollowerId, Handoff, Role},
    transport::{self, FollowOptions, WindowConfig},
};
use std::{fs, time::Duration};

fn set(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

#[test]
fn export_seed_at_retained_point_is_fixed_under_later_commits_and_follows_on() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed-at");
    let replica = fixture.path("replica");
    Primary::create(&source, id("replay")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    let first = src
        .commit(&[set(b"a", b"one"), set(b"b", b"base")])
        .unwrap();
    let second = src.commit(&[set(b"a", b"two")]).unwrap();
    let at = (first.point.timeline.clone(), first.point.lsn);
    let manifest = src.export_seed_at(&package, 1, Some(at)).unwrap();
    assert_eq!(manifest.point, first.point);
    assert_eq!(manifest.row_count, 2);

    // Commits that land after the export request must not change the package.
    let third = src.commit(&[set(b"c", b"after-export")]).unwrap();
    assert_eq!(third.point.lsn, 3);
    let snapshot = seed::load(&package).unwrap();
    assert_eq!(snapshot.point, first.point);
    assert_eq!(
        snapshot.rows.get(b"a".as_slice()).map(Vec::as_slice),
        Some(b"one".as_slice())
    );
    assert_eq!(
        snapshot.rows.get(b"b".as_slice()).map(Vec::as_slice),
        Some(b"base".as_slice())
    );
    assert!(!snapshot.rows.contains_key(b"c".as_slice()));

    let follower = FollowerId::new("replay-reader").unwrap();
    Standby::create(&replica, follower, &package).unwrap();
    let reader = Service::start("standby", &replica, &[]);
    let dst = reader.client();
    let report = dst
        .sync_standby(main.address, WindowConfig::new(2).unwrap(), 1)
        .unwrap();
    assert_eq!(report.progress.applied, second.point);
    assert_eq!(
        dst.read(&Query::exact(None, b"a".into()).unwrap())
            .unwrap()
            .get(b"a"),
        Some(b"two".as_slice())
    );
    drop(reader);
    let node = Standby::open(&replica).unwrap();
    assert_eq!(node.progress().durable, third.point);
    assert_eq!(node.progress().applied, second.point);
    assert_eq!(node.progress().base, first.point);
}

#[test]
fn export_seed_at_rejects_ahead_other_timeline_and_below_base_without_publishing() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    Primary::create(&source, id("strict")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    src.commit(&[set(b"a", b"one")]).unwrap();
    let head = src.primary_status().unwrap();
    for (label, timeline, lsn) in [
        ("ahead", head.head.timeline.clone(), head.head.lsn + 1),
        ("foreign", id("other"), 1),
    ] {
        let package = fixture.path(label);
        let result = src.export_seed_at(&package, 1, Some((timeline, lsn)));
        assert!(result.is_err(), "{label}");
        assert!(!package.exists(), "{label} published a destination");
    }
}

#[test]
fn export_seed_at_below_child_base_fails_but_the_retained_base_exports() {
    let fixture = Fixture::new();
    let parent = fixture.path("parent");
    let seed = fixture.path("seed");
    let replica = fixture.path("replica");
    let receipt = fixture.path("handoff.v1");
    Primary::create(&parent, id("parent-tl")).unwrap();
    let main = Service::start("primary", &parent, &[]);
    let src = main.client();
    let anchor = src.commit(&[set(b"a", b"one")]).unwrap();
    src.export_seed(&seed, 1).unwrap();
    let follower = FollowerId::new("child-reader").unwrap();
    Standby::create(&replica, follower.clone(), &seed).unwrap();
    ok(&[
        "pull-disk",
        path(&replica),
        &main.address.to_string(),
        "1",
        "1",
    ]);
    let grant = Handoff::new(anchor.point.clone(), follower, id("child-tl")).unwrap();
    fs::write(&receipt, src.fence(&grant).unwrap().encode()).unwrap();
    ok(&[
        "promote",
        path(&replica),
        &main.address.to_string(),
        path(&receipt),
    ]);
    drop(main);
    let child = Service::start("primary", &replica, &[]);
    let dst = child.client();
    let status = dst.primary_status().unwrap();
    assert_eq!(status.base, status.head);
    let below = fixture.path("below");
    let result = dst.export_seed_at(
        &below,
        1,
        Some((status.base.timeline.clone(), status.base.lsn - 1)),
    );
    assert!(result.is_err());
    assert!(!below.exists());
    let at_base = fixture.path("at-base");
    let manifest = dst
        .export_seed_at(
            &at_base,
            1,
            Some((status.base.timeline.clone(), status.base.lsn)),
        )
        .unwrap();
    assert_eq!(manifest.point, status.base);
}

#[test]
fn export_seed_at_origin_and_head_return_the_exact_point() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    Primary::create(&source, id("edges")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    let origin = src.primary_status().unwrap().base;
    let empty = fixture.path("origin");
    let head = fixture.path("head");
    assert_eq!(
        src.export_seed_at(&empty, 1, Some((origin.timeline.clone(), 0)))
            .unwrap()
            .point,
        origin
    );
    assert_eq!(seed::load(&empty).unwrap().rows.len(), 0);
    let batch = src.commit(&[set(b"k", b"v")]).unwrap();
    let manifest = src
        .export_seed_at(
            &head,
            1,
            Some((batch.point.timeline.clone(), batch.point.lsn)),
        )
        .unwrap();
    assert_eq!(manifest.point, batch.point);
    assert_eq!(seed::load(&head).unwrap().rows.len(), 1);
}

#[test]
fn export_seed_cli_at_point_round_trips_through_seed_check_and_init_standby() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    Primary::create(&source, id("cli")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    let first = src.commit(&[set(b"a", b"one")]).unwrap();
    src.commit(&[set(b"a", b"two"), set(b"b", b"two")]).unwrap();
    let package = fixture.path("seed");
    let output = ok(&[
        "export-seed",
        &main.address.to_string(),
        path(&package),
        "1",
        "at",
        "cli",
        "1",
    ]);
    assert!(
        output.contains(&format!("point={}", first.point)),
        "{output}"
    );
    let check = ok(&["seed-check", path(&package)]);
    assert!(
        check.starts_with(&format!("point={}", first.point)),
        "{check}"
    );
    assert!(check.contains("complete=true"), "{check}");
    let replica = fixture.path("replica");
    ok(&["init-standby", path(&replica), "cli-reader", path(&package)]);
    let reader = Service::start("standby", &replica, &[]);
    let dst = reader.client();
    assert_eq!(
        dst.read(&Query::exact(None, b"a".into()).unwrap())
            .unwrap()
            .get(b"a"),
        Some(b"one".as_slice())
    );
    let rejected = fixture.path("rejected");
    let out = run(&[
        "export-seed",
        &main.address.to_string(),
        path(&rejected),
        "1",
        "at",
        "cli",
        "99",
    ]);
    assert_eq!(out.status.code(), Some(1));
    assert!(!rejected.exists());
}

#[test]
fn concurrent_commits_during_export_do_not_change_the_requested_point() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    Primary::create(&source, id("race")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    let mut target = None;
    for index in 0..40u8 {
        let batch = src
            .commit(&[set(b"k", format!("v{index}").as_bytes())])
            .unwrap();
        if index == 20 {
            target = Some(batch.point.clone());
        }
    }
    let target = target.unwrap();
    let package = fixture.path("race");
    let expected = src
        .read(&Query::exact(Some((target.timeline.clone(), target.lsn)), b"k".into()).unwrap())
        .unwrap()
        .get(b"k")
        .map(<[u8]>::to_vec);

    // Keep committing at the source while the historical export is in flight.
    let address = main.address;
    let writer = std::thread::spawn(move || {
        let src = replicaweir::transport::Client::new(address).unwrap();
        for index in 0..80u8 {
            src.commit(&[set(b"w", format!("{index}").as_bytes())])
                .unwrap();
        }
    });
    let address = main.address;
    let at = (target.timeline.clone(), target.lsn);
    let destination = package.clone();
    let manifest = std::thread::spawn(move || {
        replicaweir::transport::Client::new(address)
            .unwrap()
            .export_seed_at(&destination, 1, Some(at))
    })
    .join()
    .unwrap()
    .unwrap();
    writer.join().unwrap();

    assert_eq!(manifest.point, target);
    let snapshot = seed::load(&package).unwrap();
    assert_eq!(snapshot.point, target);
    assert_eq!(
        snapshot.rows.get(b"k".as_slice()).map(Vec::as_slice),
        expected.as_deref()
    );
    assert!(!snapshot.rows.contains_key(b"w".as_slice()));

    // A standby seeded at the historical point catches up through every
    // batch the concurrent writer added after it.
    let replica = fixture.path("replica");
    let follower = FollowerId::new("race-reader").unwrap();
    Standby::create(&replica, follower, &package).unwrap();
    let reader = Service::start("standby", &replica, &[]);
    ok(&[
        "follow",
        &reader.address.to_string(),
        &main.address.to_string(),
        "15",
        "20",
        "20",
        "0",
    ]);
    drop(reader);
    let node = Standby::open(&replica).unwrap();
    let head = main.client().primary_status().unwrap().head;
    assert_eq!(node.progress().durable, head);
    assert_eq!(node.progress().applied, head);
    assert_eq!(node.progress().base, target);
    let expected_rows = main
        .client()
        .read(&Query::exact(None, b"w".into()).unwrap());
    let expected_rows = expected_rows.unwrap();
    assert_eq!(expected_rows.get(b"w"), Some(b"79".as_slice()));
    assert_eq!(node.snapshot().point, head);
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
