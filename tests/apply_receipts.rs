mod common;

use common::{Fixture, Service, id, ok, path, run};
use replicaweir::{
    Error, codec, disk,
    fault::{Fault, Stage},
    model::{Mutation, Point},
    primary::Primary,
    seed,
    standby::{Receipt, ReceiptBook, Standby},
    timeline::FollowerId,
    transport::WindowConfig,
};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

fn receipt_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let dir = root.join("receipts");
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(&dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(".part-") {
            continue;
        }
        files.insert(name, fs::read(entry.path()).unwrap());
    }
    files
}

/// Build a source with an empty origin seed and `count` deterministic batches
/// committed at the given clocks, plus a standby installed from that seed.
fn setup(fixture: &Fixture, tag: &str, clocks: &[u64]) -> Setup {
    let source = fixture.path(&format!("{tag}-source"));
    let package = fixture.path(&format!("{tag}-seed"));
    let replica = fixture.path(&format!("{tag}-replica"));
    let timeline = id(tag);
    Primary::create(&source, timeline.clone()).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let batches = clocks
        .iter()
        .enumerate()
        .map(|(index, clock)| {
            main.commit_at(
                *clock,
                vec![put(
                    format!("key-{index}").as_bytes(),
                    format!("value-{index}").as_bytes(),
                )],
            )
            .unwrap()
        })
        .collect();
    let follower = FollowerId::new(&format!("{tag}-reader")).unwrap();
    Standby::create(&replica, follower.clone(), &package).unwrap();
    Setup {
        source,
        package,
        replica,
        timeline,
        follower,
        main,
        batches,
    }
}

struct Setup {
    source: PathBuf,
    #[allow(dead_code)]
    package: PathBuf,
    replica: PathBuf,
    #[allow(dead_code)]
    timeline: replicaweir::model::TimelineId,
    follower: FollowerId,
    main: Primary,
    batches: Vec<replicaweir::model::Batch>,
}

/// Rewrite a freshly installed standby into the genuine v1 layout: no
/// `receipts/` directory and a single `RW-APPLIED-v1` watermark at `point`
/// carrying `changed_ms`.
fn force_v1_layout(replica: &Path, point: &Point, changed_ms: u64) {
    fs::remove_dir_all(replica.join("receipts")).unwrap();
    let record = codec::seal(&format!(
        "RW-APPLIED-v1\n{}\n{changed_ms}\n",
        codec::point_fields(point)
    ));
    disk::replace(&replica.join("applied.v1"), &record).unwrap();
}

#[test]
fn per_batch_receipts_record_identity_and_first_readable_time() {
    let fixture = Fixture::new();
    let setup = setup(&fixture, "nativercpt", &[100, 200, 300]);
    let Setup {
        replica,
        follower,
        mut main,
        batches,
        ..
    } = setup;
    let [b1, b2, b3] = batches.as_slice() else {
        panic!("three batches")
    };

    let mut node = Standby::open(&replica).unwrap();
    for batch in &batches {
        assert!(node.receive(batch).unwrap());
    }
    // Repeated delivery of an already durable batch is a no-op.
    assert!(!node.receive(b2).unwrap());

    node.apply_at(2, 1000, &mut Fault::default()).unwrap();
    assert_eq!(
        node.receipt(1).unwrap(),
        &Receipt::known(b1.point.clone(), 1000)
    );
    assert_eq!(
        node.receipt(2).unwrap(),
        &Receipt::known(b2.point.clone(), 1000)
    );
    assert!(node.receipt(3).is_none());
    assert_eq!(node.progress().applied, b2.point);
    assert_eq!(node.progress().last_applied_ms, 1000);

    // The cumulative ACK names exactly what was actually applied.
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b2.point);

    drop(node);
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.receipt(1).unwrap().readable_ms, Some(1000));
    assert_eq!(node.receipt(2).unwrap().readable_ms, Some(1000));
    assert_eq!(node.receipt_range(1, 2).unwrap().len(), 2);

    node.apply_at(1, 2000, &mut Fault::default()).unwrap();
    assert_eq!(
        node.receipt(3).unwrap(),
        &Receipt::known(b3.point.clone(), 2000)
    );
    assert_eq!(
        node.receipts().values().cloned().collect::<Vec<_>>(),
        vec![
            Receipt::known(b1.point.clone(), 1000),
            Receipt::known(b2.point.clone(), 1000),
            Receipt::known(b3.point.clone(), 2000),
        ]
    );
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b3.point);
    drop(node);
    drop(main);

    // The offline query CLI exposes the receipts and their times.
    let all = ok(&["receipts-disk", path(&replica)]);
    assert!(all.contains("receipts=3 known=3 unknown=0"));
    assert!(all.contains(&format!("receipt point={} readable_ms=1000", b1.point)));
    assert!(all.contains(&format!("receipt point={} readable_ms=2000", b3.point)));

    let one = ok(&["receipts-disk", path(&replica), "2"]);
    assert!(one.contains("receipts=1"));
    assert!(one.contains(&b2.point.to_string()));
    assert!(one.contains("readable_ms=1000"));

    let range = ok(&["receipts-disk", path(&replica), "1", "2"]);
    assert!(range.contains("receipts=2"));

    // A query past the applied prefix is an unavailable point, not a silent
    // empty answer.
    let missing = run(&["receipts-disk", path(&replica), "9"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("scope"));
}

#[test]
fn v1_watermark_reopens_into_receipts_with_preserved_and_unknown_times() {
    let fixture = Fixture::new();
    let setup = setup(&fixture, "migrate", &[10, 20, 30]);
    let Setup {
        replica,
        follower,
        mut main,
        batches,
        ..
    } = setup;
    let [b1, b2, b3] = batches.as_slice() else {
        panic!("three batches")
    };

    // Receive all batches through the new receive path (inbox only), then
    // downgrade the persisted metadata to a genuine v1 single-watermark node.
    let mut node = Standby::open(&replica).unwrap();
    for batch in &batches {
        assert!(node.receive(batch).unwrap());
    }
    drop(node);

    let recorded_ms = 9_876_543_210u64;
    force_v1_layout(&replica, &b3.point, recorded_ms);
    let legacy_bytes = fs::read(replica.join("applied.v1")).unwrap();
    assert!(!replica.join("receipts").exists());

    // Reopening from v1 performs the upgrade.
    let node = Standby::open(&replica).unwrap();
    assert_eq!(node.receipts().len(), 3);
    assert_eq!(
        node.receipt(1).unwrap(),
        &Receipt::unknown(b1.point.clone())
    );
    assert_eq!(
        node.receipt(2).unwrap(),
        &Receipt::unknown(b2.point.clone())
    );
    assert_eq!(
        node.receipt(3).unwrap(),
        &Receipt::known(b3.point.clone(), recorded_ms)
    );
    assert_eq!(node.progress().applied, b3.point);
    assert_eq!(node.progress().last_applied_ms, recorded_ms);
    assert_eq!(node.snapshot().rows[b"key-0".as_slice()], b"value-0");
    assert_eq!(node.snapshot().rows[b"key-2".as_slice()], b"value-2");

    // The original v1 watermark record and its recorded moment are preserved.
    assert_eq!(fs::read(replica.join("applied.v1")).unwrap(), legacy_bytes);
    for lsn in 1..=3u64 {
        assert!(
            replica
                .join("receipts")
                .join(format!("{lsn:020}.receipt"))
                .is_file()
        );
    }

    // The source's cumulative ACK corresponds to the migrated applied point.
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b3.point);
    drop(node);
    drop(main);

    // A second reopen is a stable no-op upgrade.
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.receipts().len(), 3);
    assert_eq!(node.receipt(3).unwrap().readable_ms, Some(recorded_ms));
    assert!(node.receipt(1).unwrap().readable_ms.is_none());

    // Batches arriving after the upgrade still publish in order with fresh
    // first-readable moments.
    let mut main = Primary::open(&setup.source).unwrap();
    let b4 = main.commit_at(40, vec![put(b"key-3", b"value-3")]).unwrap();
    assert!(node.receive(&b4).unwrap());
    node.apply_at(1, 555, &mut Fault::default()).unwrap();
    assert_eq!(
        node.receipt(4).unwrap(),
        &Receipt::known(b4.point.clone(), 555)
    );
    assert_eq!(node.progress().applied, b4.point);
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b4.point);
}

#[test]
fn interrupted_upgrade_resumes_without_duplicate_receipts_or_rewrites() {
    let fixture = Fixture::new();
    let setup = setup(&fixture, "partial", &[10, 20, 30]);
    let Setup {
        replica,
        follower,
        mut main,
        batches,
        ..
    } = setup;
    let [b1, b2, b3] = batches.as_slice() else {
        panic!("three batches")
    };

    let mut node = Standby::open(&replica).unwrap();
    for batch in &batches {
        assert!(node.receive(batch).unwrap());
    }
    drop(node);

    let recorded_ms = 4242u64;
    force_v1_layout(&replica, &b3.point, recorded_ms);

    // Simulate an upgrade killed after the first receipt file was published.
    let base = Point::origin(id("partial"));
    let mut partial = ReceiptBook::create(&replica.join("receipts"), &base).unwrap();
    partial
        .publish(&Receipt::unknown(b1.point.clone()))
        .unwrap();
    drop(partial);
    let first_bytes = fs::read(
        replica
            .join("receipts")
            .join("00000000000000000001.receipt"),
    )
    .unwrap();

    // Reopen resumes the upgrade; the published receipt is untouched.
    let node = Standby::open(&replica).unwrap();
    assert_eq!(node.receipts().len(), 3);
    assert_eq!(
        fs::read(
            replica
                .join("receipts")
                .join("00000000000000000001.receipt")
        )
        .unwrap(),
        first_bytes
    );
    assert_eq!(
        node.receipt(1).unwrap(),
        &Receipt::unknown(b1.point.clone())
    );
    assert_eq!(
        node.receipt(2).unwrap(),
        &Receipt::unknown(b2.point.clone())
    );
    assert_eq!(
        node.receipt(3).unwrap(),
        &Receipt::known(b3.point.clone(), recorded_ms)
    );
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b3.point);

    // Every receipt byte stays stable across further restarts and idempotent
    // apply calls; no second file ever appears for a published batch.
    let before = receipt_files(&replica);
    drop(node);
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.apply(10, &mut Fault::default()).unwrap(), 0);
    drop(node);
    let node = Standby::open(&replica).unwrap();
    assert_eq!(receipt_files(&replica), before);
    assert_eq!(node.receipts().len(), 3);
}

#[test]
fn interrupted_apply_keeps_receipt_prefix_and_continues_in_order() {
    let fixture = Fixture::new();
    let setup = setup(&fixture, "applyfault", &[10, 20, 30, 40]);
    let Setup {
        replica,
        follower,
        mut main,
        batches,
        ..
    } = setup;
    let [b1, b2, b3, b4] = batches.as_slice() else {
        panic!("four batches")
    };

    let mut node = Standby::open(&replica).unwrap();
    for batch in &batches {
        assert!(node.receive(batch).unwrap());
    }
    let interrupted = node.apply_at(3, 77, &mut Fault::returning(Stage::AfterApply));
    assert!(matches!(interrupted, Err(Error::Fault(Stage::AfterApply))));
    assert_eq!(node.receipt(1).unwrap().readable_ms, Some(77));
    assert!(node.receipt(2).is_none());
    drop(node);

    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.progress().applied.lsn, 1);
    assert_eq!(node.progress().last_applied_ms, 77);
    assert_eq!(node.progress().pending(), 3);
    assert_eq!(node.receipt(1).unwrap().point, b1.point);
    assert_eq!(node.receipt(1).unwrap().readable_ms, Some(77));

    let applied_now = node.apply_at(3, 88, &mut Fault::default()).unwrap();
    assert_eq!(applied_now, 3);
    assert_eq!(
        node.receipt(2).unwrap(),
        &Receipt::known(b2.point.clone(), 88)
    );
    assert_eq!(
        node.receipt(3).unwrap(),
        &Receipt::known(b3.point.clone(), 88)
    );
    assert_eq!(
        node.receipt(4).unwrap(),
        &Receipt::known(b4.point.clone(), 88)
    );
    assert_eq!(node.progress().applied, b4.point);

    assert_eq!(node.snapshot(), main.snapshot());
    main.record_ack(node.progress().ack()).unwrap();
    assert_eq!(main.ack(&follower).unwrap().applied, b4.point);
    drop(node);
    drop(main);

    let before = receipt_files(&replica);
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.receipts().len(), 4);
    assert_eq!(node.apply(10, &mut Fault::default()).unwrap(), 0);
    drop(node);
    let node = Standby::open(&replica).unwrap();
    assert_eq!(receipt_files(&replica), before);
    assert_eq!(node.progress().applied, b4.point);
}

#[test]
fn receipt_book_publication_is_idempotent_and_never_rewrites() {
    let fixture = Fixture::new();
    let dir = fixture.path("receipts");
    let base = Point::origin(id("book"));
    let mut book = ReceiptBook::create(&dir, &base).unwrap();
    let first = Receipt::known(
        Point {
            timeline: id("book"),
            lsn: 1,
            chain: codec::digest(b"identity-1"),
        },
        123,
    );
    assert!(book.publish(&first).unwrap());
    assert!(!book.publish(&first).unwrap());

    // Same batch identity with a different first-readable moment is rejected
    // and leaves no additional file.
    let rewritten = Receipt::known(first.point.clone(), 999);
    assert!(matches!(book.publish(&rewritten), Err(Error::Conflict(_))));
    let receipt_count = fs::read_dir(&dir)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".receipt")
        })
        .count();
    assert_eq!(receipt_count, 1);

    // Publication must stay in LSN order.
    let third = Receipt::known(
        Point {
            timeline: id("book"),
            lsn: 3,
            chain: codec::digest(b"identity-3"),
        },
        1,
    );
    assert!(book.publish(&third).is_err());

    // Reopening loads the single original receipt with its first moment.
    let reopened = ReceiptBook::open(&dir, &base).unwrap();
    assert_eq!(reopened.get(1).unwrap(), &first);
    assert_eq!(reopened.len(), 1);
}

#[test]
fn running_standby_serves_receipts_over_rpc_and_cli() {
    let fixture = Fixture::new();
    let source = fixture.path("rpc-source");
    let package = fixture.path("rpc-seed");
    let replica = fixture.path("rpc-replica");
    Primary::create(&source, id("rpcrcpt")).unwrap();
    let main = Service::start("primary", &source, &[]);
    let src = main.client();
    src.export_seed(&package, 2).unwrap();
    let follower = FollowerId::new("rpc-reader").unwrap();
    Standby::create(&replica, follower.clone(), &package).unwrap();
    let reader = Service::start("standby", &replica, &[]);
    let dst = reader.client();

    let b1 = src.commit(&[put(b"a", b"1")]).unwrap();
    let b2 = src.commit(&[put(b"b", b"2")]).unwrap();
    let credit = WindowConfig::new(2).unwrap();
    let report = dst.sync_standby(main.address, credit, 2).unwrap();
    assert_eq!(report.received, 2);
    assert_eq!(report.applied, 2);

    let all = dst.receipts(None).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].point, b1.point);
    assert_eq!(all[1].point, b2.point);
    assert!(all[0].readable_ms.is_some());
    assert!(all[1].readable_ms.is_some());
    let status = dst.standby_status().unwrap();
    assert_eq!(status.applied, b2.point);
    assert_eq!(status.last_applied_ms, all[1].readable_ms.unwrap());
    let last = dst.receipts(Some((2, 2))).unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].point, b2.point);
    let reversed = dst.receipts(Some((3, 2)));
    assert!(matches!(
        reversed,
        Err(Error::Remote { .. }) | Err(Error::Invalid(_))
    ));

    // Online CLI query against the running service.
    let address = reader.address.to_string();
    let out = ok(&["receipts", &address]);
    assert!(out.contains("receipts=2 known=2 unknown=0"));
    assert!(out.contains(&b1.point.to_string()));
    let one = ok(&["receipts", &address, "1"]);
    assert!(one.contains("receipts=1"));
    let ranged = ok(&["receipts", &address, "1", "2"]);
    assert!(ranged.contains("receipts=2"));

    // The offline disk command works once the service releases the lock, and
    // accepts the descriptive alias.
    drop(reader);
    let offline = ok(&["receipts-disk", path(&replica)]);
    assert!(offline.contains("receipts=2"));
    let alias = ok(&["apply-receipts-disk", path(&replica), "2"]);
    assert!(alias.contains(&b2.point.to_string()));
    drop(main);
}
