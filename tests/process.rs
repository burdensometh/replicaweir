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
        // The inherited fork point stays readable on the parent timeline and
        // returns the parent point identity, not the child's same-LSN point.
        let inherited = child
            .read(&Query::exact(Some((id("parent"), actual.lsn)), b"a".into()).unwrap())
            .unwrap();
        assert_eq!(inherited.point, actual);
        assert_eq!(inherited.get(b"a"), Some(b"fenced-value".as_slice()));
        // The same LSN on the child timeline is a distinct chain point.
        let same_lsn = child
            .read(&Query::exact(Some((id(stage), actual.lsn)), b"a".into()).unwrap())
            .unwrap();
        assert_eq!(same_lsn.point.timeline, id(stage));
        assert_eq!(same_lsn.point.lsn, actual.lsn);
        assert_ne!(same_lsn.point, actual);
        assert_eq!(same_lsn.get(b"a"), Some(b"fenced-value".as_slice()));
        // Only the exact fork anchor is retained on the ancestor timeline.
        let missing = Query::exact(
            Some((id("parent"), actual.lsn.saturating_sub(1))),
            b"a".into(),
        )
        .unwrap();
        assert!(child.read(&missing).is_err());
        let foreign = Query::exact(Some((id("unrelated"), actual.lsn)), b"a".into()).unwrap();
        assert!(child.read(&foreign).is_err());

        // Reopen the new primary: the ancestor point remains readable while
        // child-timeline commits continue from the next LSN.
        drop(promoted);
        let restarted_child = Service::start("primary", &replica_path, &[]);
        let child = restarted_child.client();
        let again = child
            .read(&Query::exact(Some((id("parent"), actual.lsn)), b"a".into()).unwrap())
            .unwrap();
        assert_eq!(again.point, actual);
        let continued = child.commit(&[set(b"branch", b"second-commit")]).unwrap();
        assert_eq!(continued.point.timeline, id(stage));
        assert_eq!(continued.point.lsn, actual.lsn + 2);

        drop(restarted_child);
        drop(main);
        let restarted_old = Service::start("primary", &main_path, &[]);
        assert!(restarted_old.client().primary_status().unwrap().fenced);
        assert!(
            restarted_old
                .client()
                .commit(&[set(b"illegal", b"no")])
                .is_err()
        );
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
fn new_primary_reads_inherited_ancestor_points_with_explicit_gaps() {
    let fixture = Fixture::new();
    let source_dir = fixture.path("source");
    let standby_dir = fixture.path("standby");
    let seed_dir = fixture.path("seed");
    let receipt = fixture.path("handoff.v1");
    let history = fixture.path("history.tsv");
    Primary::create(&source_dir, id("line")).unwrap();
    let main = Service::start("primary", &source_dir, &[]);
    let src = main.client();
    // Two batches on the parent timeline; the seed is exported at LSN 1 so the
    // standby inbox genuinely contains the LSN 2 anchor batch.
    let first = src
        .commit(&[set(b"a", b"one"), set(b"b", b"keep")])
        .unwrap();
    src.export_seed(&seed_dir, 2).unwrap();
    let follower = FollowerId::new("line-reader").unwrap();
    Standby::create(&standby_dir, follower.clone(), &seed_dir).unwrap();
    let reader = Service::start("standby", &standby_dir, &[]);
    let dst = reader.client();
    let second = src
        .commit(&[set(b"a", b"two"), Mutation::Delete(b"b".into())])
        .unwrap();
    let anchor = second.point.clone();
    let credit = WindowConfig::new(2).unwrap();
    dst.sync_standby(main.address, credit, 1).unwrap();
    assert_eq!(dst.standby_status().unwrap().applied, anchor);
    drop(reader);

    // Planned handoff: fence the source, promote the standby, start the child.
    let grant = Handoff::new(anchor.clone(), follower, id("branch")).unwrap();
    let grant = src.fence(&grant).unwrap();
    fs::write(&receipt, grant.encode()).unwrap();
    ok(&[
        "promote",
        path(&standby_dir),
        &main.address.to_string(),
        path(&receipt),
    ]);
    let child_service = Service::start("primary", &standby_dir, &[]);
    let child = child_service.client();
    let third = child.commit(&[set(b"c", b"child-row")]).unwrap();
    assert_eq!(third.point.timeline, id("branch"));
    assert_eq!(third.point.lsn, anchor.lsn + 1);

    // The parent fork anchor is readable on the parent timeline and returns
    // the parent point identity and parent rows.
    let inherited = child
        .read(&Query::exact(Some((id("line"), anchor.lsn)), b"a".into()).unwrap())
        .unwrap();
    assert_eq!(inherited.point, anchor);
    assert_eq!(inherited.get(b"a"), Some(b"two".as_slice()));
    let inherited_deleted = child
        .read(&Query::exact(Some((id("line"), anchor.lsn)), b"b".into()).unwrap())
        .unwrap();
    assert_eq!(inherited_deleted.point, anchor);
    assert_eq!(inherited_deleted.get(b"b"), None);

    // The same LSN on the child timeline is the distinct fork base point.
    let same_lsn = child
        .read(&Query::exact(Some((id("branch"), anchor.lsn)), b"a".into()).unwrap())
        .unwrap();
    assert_eq!(same_lsn.point.timeline, id("branch"));
    assert_eq!(same_lsn.point.lsn, anchor.lsn);
    assert_ne!(same_lsn.point, anchor);
    assert_eq!(same_lsn.get(b"a"), Some(b"two".as_slice()));

    // Ancestor queries are bounded to the inherited fork anchor.
    let earlier = Query::exact(Some((id("line"), first.point.lsn)), b"a".into()).unwrap();
    assert!(matches!(child.read(&earlier), Err(Error::Remote { code, .. }) if code == "scope"));
    let beyond = Query::exact(Some((id("line"), anchor.lsn + 1)), b"a".into()).unwrap();
    assert!(matches!(child.read(&beyond), Err(Error::Remote { code, .. }) if code == "scope"));
    let unrelated = Query::exact(Some((id("elsewhere"), anchor.lsn)), b"a".into()).unwrap();
    assert!(matches!(child.read(&unrelated), Err(Error::Remote { code, .. }) if code == "scope"));

    // Reopen the new primary: the same ancestor point is still readable and
    // child-timeline commits continue at the next LSN.
    drop(child_service);
    let restarted = Service::start("primary", &standby_dir, &[]);
    let child = restarted.client();
    let again = child
        .read(&Query::exact(Some((id("line"), anchor.lsn)), b"a".into()).unwrap())
        .unwrap();
    assert_eq!(again.point, anchor);
    let fourth = child.commit(&[set(b"d", b"more")]).unwrap();
    assert_eq!(fourth.point.timeline, id("branch"));
    assert_eq!(fourth.point.lsn, anchor.lsn + 2);
    drop(restarted);
    drop(main);

    // Offline audit-reads against the promoted node reports inherited values,
    // explicit unavailable points and counts only child-log journal reads.
    fs::write(
        &history,
        format!(
            "RW-HISTORY-QUERIES-v1\n\
             anchor\tline\t{}\t61\n\
             earlier\tline\t{}\t61\n\
             foreign\telsewhere\t{}\t61\n\
             childhead\tbranch\t{}\t63\n",
            anchor.lsn, first.point.lsn, anchor.lsn, third.point.lsn
        ),
    )
    .unwrap();
    let audit = ok(&["audit-reads", "primary", path(&standby_dir), path(&history)]);
    assert!(audit.contains("queries=4 journal_reads=1"), "{audit}");
    assert!(
        audit.contains(&format!(
            "query=anchor key=61 point={} value=74776f",
            anchor
        )),
        "{audit}"
    );
    assert!(
        audit.contains("query=earlier key=61 unavailable="),
        "{audit}"
    );
    assert!(
        audit.contains("query=foreign key=61 unavailable="),
        "{audit}"
    );
    assert!(
        audit.contains(&format!(
            "query=childhead key=63 point={} value=6368696c642d726f77",
            third.point
        )),
        "{audit}"
    );

    // Offline read-disk serves the same ancestor anchor and rejects gaps.
    let disk_read = ok(&[
        "read-disk",
        "primary",
        path(&standby_dir),
        "at",
        "line",
        &anchor.lsn.to_string(),
        "key",
        "61",
    ]);
    assert!(
        disk_read.contains(&format!("point={anchor}")),
        "{disk_read}"
    );
    assert!(disk_read.contains("61\t74776f"), "{disk_read}");
    let gap = run(&[
        "read-disk",
        "primary",
        path(&standby_dir),
        "at",
        "line",
        &first.point.lsn.to_string(),
        "key",
        "61",
    ]);
    assert_eq!(gap.status.code(), Some(1));
}

#[test]
fn ancestor_reads_fail_closed_when_the_archived_anchor_disagrees() {
    let fixture = Fixture::new();
    let source_dir = fixture.path("source");
    let standby_dir = fixture.path("standby");
    let seed_dir = fixture.path("seed");
    let receipt = fixture.path("handoff.v1");
    Primary::create(&source_dir, id("line")).unwrap();
    let main = Service::start("primary", &source_dir, &[]);
    let src = main.client();
    src.commit(&[set(b"a", b"one")]).unwrap();
    src.export_seed(&seed_dir, 1).unwrap();
    let follower = FollowerId::new("tamper-reader").unwrap();
    Standby::create(&standby_dir, follower.clone(), &seed_dir).unwrap();
    let reader = Service::start("standby", &standby_dir, &[]);
    let dst = reader.client();
    let second = src.commit(&[set(b"a", b"two")]).unwrap();
    let anchor = second.point.clone();
    dst.sync_standby(main.address, WindowConfig::new(1).unwrap(), 1)
        .unwrap();
    drop(reader);
    let grant = Handoff::new(anchor.clone(), follower, id("branch")).unwrap();
    fs::write(&receipt, src.fence(&grant).unwrap().encode()).unwrap();
    ok(&[
        "promote",
        path(&standby_dir),
        &main.address.to_string(),
        path(&receipt),
    ]);
    drop(main);

    // Tamper with the archived base manifest checksum so it no longer closes
    // over the inherited anchor; the ancestor read must surface corruption
    // rather than return unverifiable rows.
    let manifest = standby_dir.join("primary/base/manifest.v1");
    let mut bytes = fs::read(&manifest).unwrap();
    let checksum_row = bytes
        .windows(8)
        .position(|window| window == b"checksum")
        .unwrap();
    let digit = checksum_row + b"checksum\t".len();
    bytes[digit] = if bytes[digit] == b'0' { b'1' } else { b'0' };
    fs::write(&manifest, bytes).unwrap();
    let broken = run(&[
        "read-disk",
        "primary",
        path(&standby_dir),
        "at",
        "line",
        &anchor.lsn.to_string(),
        "key",
        "61",
    ]);
    assert_eq!(broken.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&broken.stderr).contains("checksum"),
        "{}",
        String::from_utf8_lossy(&broken.stderr)
    );
    // The child timeline itself also refuses to open on the broken archive.
    let latest = run(&[
        "read-disk",
        "primary",
        path(&standby_dir),
        "latest",
        "key",
        "61",
    ]);
    assert_eq!(latest.status.code(), Some(1));
}
