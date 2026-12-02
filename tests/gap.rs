mod common;

use common::{Fixture, Service, id, ok, path};
use replicaweir::{
    Error,
    fault::Fault,
    inspect::{self, Query},
    model::{Batch, Mutation},
    primary::Primary,
    seed,
    standby::Standby,
    timeline::FollowerId,
    transport::WindowConfig,
};
use std::fs;

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

#[test]
fn out_of_order_batches_are_held_until_the_gap_fills() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("gapflow")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit(vec![put(b"a", b"1")]).unwrap();
    let second = main.commit(vec![put(b"b", b"2")]).unwrap();
    let third = main.commit(vec![put(b"c", b"3")]).unwrap();

    let replica = fixture.path("replica");
    Standby::create(&replica, FollowerId::new("gap-reader").unwrap(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();

    // Deliver the later window (LSN 2 then 3) before LSN 1 ever arrives.
    assert!(node.receive(&second).unwrap());
    assert!(node.receive(&third).unwrap());
    let progress = node.progress();
    // The durable prefix and reads cannot pass the missing LSN 1.
    assert_eq!(progress.durable.lsn, 0);
    assert_eq!(progress.applied.lsn, 0);
    assert_eq!(progress.pending(), 0);
    assert_eq!(node.held_batches(), 2);
    assert!(node.point(2).is_err());
    assert!(node.received(2).is_err());
    assert!(node.snapshot_at(2).is_err());
    assert!(node.snapshot().rows.is_empty());
    // Nothing applies while the gap is open.
    assert_eq!(node.apply(4, &mut Fault::default()).unwrap(), 0);

    // Filling the gap releases the whole held run onto the prefix at once.
    assert!(node.receive(&first).unwrap());
    let progress = node.progress();
    assert_eq!(progress.durable, third.point);
    assert_eq!(node.held_batches(), 0);
    assert_eq!(node.point(2).unwrap(), &second.point);

    // The applied frontier still only moves under an explicit apply.
    assert_eq!(node.apply(2, &mut Fault::default()).unwrap(), 2);
    assert_eq!(node.progress().applied, second.point);
    assert_eq!(
        node.snapshot().rows.get(b"b".as_slice()),
        Some(&b"2".to_vec())
    );
    assert!(node.snapshot().rows.get(b"c".as_slice()).is_none());
    assert_eq!(node.apply(2, &mut Fault::default()).unwrap(), 1);
    assert_eq!(node.progress().applied, third.point);
    assert_eq!(main.snapshot().rows, node.snapshot().rows);
}

#[test]
fn held_batches_survive_restart_and_only_the_gap_is_refetched() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("restart")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit(vec![put(b"a", b"1")]).unwrap();
    let second = main.commit(vec![put(b"b", b"2")]).unwrap();
    let third = main.commit(vec![put(b"c", b"3")]).unwrap();
    drop(main);

    let replica = fixture.path("replica");
    Standby::create(
        &replica,
        FollowerId::new("restart-reader").unwrap(),
        &package,
    )
    .unwrap();
    {
        let mut node = Standby::open(&replica).unwrap();
        node.receive(&second).unwrap();
        node.receive(&third).unwrap();
        assert_eq!(node.held_batches(), 2);
        // Both held batches are real durable files, not staging artifacts.
        let files: Vec<_> = fs::read_dir(replica.join("inbox"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(files.len(), 2);
        assert!(files.iter().all(|name| name.ends_with(".batch")));
    }

    // Restart the standby process: held batches must still be on disk.
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.held_batches(), 2);
    assert_eq!(node.progress().durable.lsn, 0);

    // Only the missing batch is needed to close the gap.
    node.receive(&first).unwrap();
    assert_eq!(node.held_batches(), 0);
    assert_eq!(node.progress().durable, third.point);
    node.apply(3, &mut Fault::default()).unwrap();
    assert_eq!(node.progress().applied, third.point);

    // A further restart rebuilds the prefix and applied snapshot identically.
    drop(node);
    let reopened = Standby::open(&replica).unwrap();
    assert_eq!(reopened.progress().durable, third.point);
    assert_eq!(reopened.progress().applied, third.point);
    assert_eq!(reopened.held_batches(), 0);
}

#[test]
fn duplicate_batches_apply_once_and_divergent_content_conflicts() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("dup")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit(vec![put(b"a", b"1")]).unwrap();
    let second = main.commit(vec![put(b"b", b"2")]).unwrap();
    drop(main);

    let replica = fixture.path("replica");
    Standby::create(&replica, FollowerId::new("dup-reader").unwrap(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();

    // Re-sending a held batch is idempotent and never creates a second file.
    assert!(node.receive(&second).unwrap());
    assert!(!node.receive(&second).unwrap());
    assert_eq!(fs::read_dir(replica.join("inbox")).unwrap().count(), 1);

    // Same LSN and chain identity but altered payload must conflict.
    let forged = Batch {
        operations: vec![put(b"b", b"evil")],
        ..second.clone()
    };
    assert!(matches!(node.receive(&forged), Err(Error::Conflict(_))));
    assert_eq!(fs::read_dir(replica.join("inbox")).unwrap().count(), 1);

    node.receive(&first).unwrap();
    // After promotion into the prefix the identical re-send still applies once.
    assert!(!node.receive(&second).unwrap());
    assert_eq!(fs::read_dir(replica.join("inbox")).unwrap().count(), 2);

    // A conflicting chain identity at an already-prefixed LSN is rejected.
    let divergent = Batch::new(
        &first.point,
        first.committed_ms,
        vec![put(b"b", b"different")],
    )
    .unwrap();
    assert!(matches!(node.receive(&divergent), Err(Error::Conflict(_))));
    // The forged payload still conflicts now that LSN 2 is in the prefix.
    assert!(matches!(node.receive(&forged), Err(Error::Conflict(_))));

    node.apply(2, &mut Fault::default()).unwrap();
    assert_eq!(
        node.snapshot().rows.get(b"b".as_slice()),
        Some(&b"2".to_vec())
    );
}

#[test]
fn sync_closes_held_gaps_and_keeps_receipts_at_the_prefix() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("syncgap")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    src.export_seed(&package, 2).unwrap();
    let follower = FollowerId::new("sync-reader").unwrap();
    let replica = fixture.path("replica");
    Standby::create(&replica, follower.clone(), &package).unwrap();

    // Commit four batches on the source.
    let points: Vec<_> = (0..4)
        .map(|i| src.commit(&[put(b"k", &[b'0' + i as u8])]).unwrap().point)
        .collect();

    // Park the later batches 2..=4 on the standby, leaving LSN 1 as the gap
    // that the ordinary sync flow must fetch.
    {
        let mut node = Standby::open(&replica).unwrap();
        for lsn in [2u64, 3, 4] {
            node.receive(&src.batch(lsn).unwrap()).unwrap();
        }
        assert_eq!(node.held_batches(), 3);
        assert_eq!(node.progress().durable.lsn, 0);
    }

    let reader = Service::start("standby", &replica, &[]);
    let dst = reader.client();
    let credit = WindowConfig::new(2).unwrap();

    // First sync pulls from the durable point (LSN 0): the window carries
    // LSN 1..=2, LSN 1 fills the gap and the held run cascades.
    let report = dst.sync_standby(main.address, credit, 1).unwrap();
    let progress = &report.progress;
    assert_eq!(progress.durable, points[3]);
    assert_eq!(progress.applied, points[0]);
    assert!(report.received >= 1);

    // The source receipt never acknowledged past the contiguous prefix.
    let ack = src.ack_status(&follower).unwrap();
    assert_eq!(ack.durable, points[3]);
    assert_eq!(ack.applied, points[0]);

    // A read at the not-yet-applied LSN 4 is refused over the wire.
    let unapplied = Query::exact(Some((id("syncgap"), 4)), b"k".to_vec()).unwrap();
    assert!(dst.read(&unapplied).is_err());
    // A read at the applied LSN 1 still succeeds.
    let applied = Query::exact(Some((id("syncgap"), 1)), b"k".to_vec()).unwrap();
    assert!(dst.read(&applied).is_ok());

    let lag = inspect::lag(src, dst).unwrap();
    assert_eq!(lag.due_to_receive, 0);
    assert_eq!(lag.due_to_apply, 3);

    // Following to the head applies the remaining contiguous batches.
    let options =
        replicaweir::transport::FollowOptions::new(4, 2, std::time::Duration::ZERO, credit)
            .unwrap();
    let result = replicaweir::transport::follow_with_wait(
        main.address,
        reader.client(),
        options,
        |_| {},
        |_| panic!("zero pause"),
    )
    .unwrap();
    assert!(result.reached);
    assert_eq!(result.final_progress.applied, points[3]);
    assert_eq!(src.ack_status(&follower).unwrap().applied, points[3]);
    drop(reader);
    let reopened = Standby::open(&replica).unwrap();
    assert_eq!(reopened.held_batches(), 0);
}

#[test]
fn held_gap_does_not_block_archive_audit_of_the_prefix() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("archive")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit(vec![put(b"a", b"1")]).unwrap();
    let second = main.commit(vec![put(b"b", b"2")]).unwrap();
    let third = main.commit(vec![put(b"c", b"3")]).unwrap();
    drop(main);

    let replica = fixture.path("replica");
    Standby::create(
        &replica,
        FollowerId::new("archive-reader").unwrap(),
        &package,
    )
    .unwrap();
    let mut node = Standby::open(&replica).unwrap();
    // Hold LSN 3 beyond a gap, keep 1..=2 contiguous.
    node.receive(&first).unwrap();
    node.receive(&third).unwrap();
    assert_eq!(node.progress().durable, first.point);
    assert_eq!(node.held_batches(), 1);
    node.receive(&second).unwrap();
    assert_eq!(node.progress().durable, third.point);
    node.apply(2, &mut Fault::default()).unwrap();
    drop(node);

    // Archive verification walks only the contiguous durable prefix.
    let report =
        inspect::verify_archive(inspect::ArchiveKind::Standby, &replica, Some((0, 3))).unwrap();
    assert_eq!(report.checked, 3);
    assert_eq!(report.visible.lsn, 2);
    assert_eq!(report.durable, third.point);
}

#[test]
fn multiple_disconnected_gaps_fill_independently_and_cascade() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("multigap")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let batches: Vec<_> = (0..5)
        .map(|i| main.commit(vec![put(b"k", &[b'a' + i as u8])]).unwrap())
        .collect();
    drop(main);

    let replica = fixture.path("replica");
    Standby::create(&replica, FollowerId::new("multi-reader").unwrap(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();

    // Hold LSN 2 and LSN 4, leaving gaps at 1 and 3 (LSNs are 1-based here).
    node.receive(&batches[1]).unwrap(); // LSN 2 held
    node.receive(&batches[3]).unwrap(); // LSN 4 held
    assert_eq!(node.held_batches(), 2);
    assert_eq!(node.progress().durable.lsn, 0);

    // Filling only LSN 1 releases LSN 2 but stops at the missing LSN 3.
    node.receive(&batches[0]).unwrap();
    assert_eq!(node.progress().durable, batches[1].point);
    assert_eq!(node.held_batches(), 1);
    assert!(node.point(4).is_err());

    // Delivering LSN 3 closes the second gap and cascades LSN 4, then LSN 5
    // once it too arrives.
    node.receive(&batches[2]).unwrap();
    assert_eq!(node.progress().durable, batches[3].point);
    assert_eq!(node.held_batches(), 0);
    node.receive(&batches[4]).unwrap();
    assert_eq!(node.progress().durable, batches[4].point);

    node.apply(5, &mut Fault::default()).unwrap();
    assert_eq!(node.progress().applied, batches[4].point);
    assert_eq!(
        node.snapshot().rows.get(b"k".as_slice()),
        Some(&b"e".to_vec())
    );
}

#[test]
fn held_gap_survives_a_hard_process_restart_and_pull_disk_closes_it() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    Primary::create(&source, id("crashgap")).unwrap();
    let server = Service::start("primary", &source, &[]);
    let src = server.client();
    src.export_seed(&package, 2).unwrap();
    // Three source batches.
    let head = src.commit(&[put(b"a", b"1")]).unwrap();
    src.commit(&[put(b"b", b"2")]).unwrap();
    let third = src.commit(&[put(b"c", b"3")]).unwrap().point;

    let replica = fixture.path("replica");
    Standby::create(&replica, FollowerId::new("crash-reader").unwrap(), &package).unwrap();

    // Park LSN 2 and 3 while LSN 1 is missing.
    {
        let mut node = Standby::open(&replica).unwrap();
        node.receive(&src.batch(2).unwrap()).unwrap();
        node.receive(&src.batch(3).unwrap()).unwrap();
        assert_eq!(node.held_batches(), 2);
    }

    // A fresh process still sees the retained gap and reports no durable headway.
    let reopened = Standby::open(&replica).unwrap();
    assert_eq!(reopened.held_batches(), 2);
    assert_eq!(reopened.progress().durable.lsn, 0);
    drop(reopened);

    // The ordinary offline sync resumes from the durable point and fetches the
    // missing LSN 1; the held run then cascades onto the prefix.
    let output = ok(&[
        "pull-disk",
        path(&replica),
        &server.address.to_string(),
        "3",
        "1",
    ]);
    assert!(output.contains("durable="));
    let node = Standby::open(&replica).unwrap();
    assert_eq!(node.held_batches(), 0);
    assert_eq!(node.progress().durable, third);
    assert_eq!(node.progress().applied, head.point);
}
