mod common;

use common::{Fixture, id};
use replicaweir::{
    Error, codec,
    fault::{Fault, Stage},
    inspect::{self, ArchiveKind, AttributionStatus, Latency, Sample},
    model::{Batch, Mutation, Point},
    primary::{Primary, ack::Ack},
    seed,
    standby::Standby,
    timeline::{FollowerId, Handoff},
    transport::WindowConfig,
};
use std::{fs, io::Cursor};

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

#[test]
fn v1_batch_is_canonical_binary_safe_and_strict() {
    let origin = Point::origin(id("canon"));
    let batch = Batch::new(
        &origin,
        123,
        vec![
            put(b"a\0", b""),
            put(b"b", b"\xff\n"),
            Mutation::Delete(b"a\0".into()),
        ],
    )
    .unwrap();
    let data = batch.encode();
    let body = std::str::from_utf8(&data).unwrap();
    assert!(body.starts_with("RW-BATCH-v1\ncanon\t1\t"));
    assert!(body.contains("put\t6100\t\nput\t62\tff0a\ndelete\t6100\n"));
    assert_eq!(Batch::decode(&data).unwrap(), batch);
    let mut changed = data.clone();
    changed[3] ^= 1;
    assert!(matches!(Batch::decode(&changed), Err(Error::Corrupt(_))));
    assert!(Batch::decode(&data[..data.len() - 1]).is_err());
    assert!(Batch::new(&origin, 0, vec![put(b"", b"value")]).is_err());
}

#[test]
fn v1_writers_reopen_primary_seed_standby_and_config() {
    let fixture = Fixture::new();
    let source = fixture.path("primary");
    let package = fixture.path("old-seed");
    let replica = fixture.path("standby");
    let config = fixture.path("window.v1");
    let timeline = id("compat");
    let follower = FollowerId::new("read01").unwrap();
    Primary::create(&source, timeline).unwrap();
    let mut main = Primary::open(&source).unwrap();
    let first = main
        .commit_at(1234, vec![put(b"binary\0", b"\xff\0"), put(b"empty", b"")])
        .unwrap();
    let manifest = seed::write(&package, main.snapshot(), 1).unwrap();
    let next = main
        .commit_at(
            1244,
            vec![Mutation::Delete(b"binary\0".into()), put(b"new", b"x")],
        )
        .unwrap();
    let third = main.commit_at(1254, vec![put(b"fresh", b"y")]).unwrap();
    assert_eq!(manifest.point, first.point);
    assert!(
        fs::read(package.join("manifest.v1"))
            .unwrap()
            .starts_with(b"RW-SEED-v1\n")
    );
    assert_eq!(seed::load(&package).unwrap().rows[b"empty".as_slice()], b"");
    let config_values = WindowConfig::new(2).unwrap();
    config_values.write(&config).unwrap();
    assert_eq!(WindowConfig::read(&config).unwrap(), config_values);

    Standby::create(&replica, follower.clone(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();
    assert!(node.receive(&next).unwrap());
    assert!(!node.receive(&next).unwrap());
    assert!(node.receive(&third).unwrap());
    node.apply(1, &mut Fault::default()).unwrap();
    main.record_ack(node.progress().ack()).unwrap();
    drop(node);
    drop(main);

    let main = Primary::open(&source).unwrap();
    let mut node = Standby::open(&replica).unwrap();
    assert!(
        fs::read(replica.join("applied.v1"))
            .unwrap()
            .starts_with(b"RW-APPLIED-v1\n")
    );
    assert_eq!(node.progress().durable, third.point);
    assert_eq!(node.progress().applied, next.point);
    assert_eq!(main.ack(&follower).unwrap(), &node.progress().ack());
    assert!(!node.snapshot().rows.contains_key(b"fresh".as_slice()));
    assert!(!node.snapshot().rows.contains_key(b"binary\0".as_slice()));
    assert!(node.snapshot_at(third.point.lsn).is_err());
    node.apply(1, &mut Fault::default()).unwrap();
    assert_eq!(main.snapshot(), node.snapshot());

    drop(node);
    drop(main);
    let report = inspect::verify_archive(ArchiveKind::Standby, &replica, Some((1, 3))).unwrap();
    assert_eq!(report.checked, 2);
    assert_eq!(report.mutations, 3);
    assert_eq!(report.visible.lsn, 3);

    let history = fixture.path("queries.tsv");
    fs::write(&history,
        "RW-HISTORY-QUERIES-v1\nold\tcompat\t2\t6e6577\nagain\tcompat\t2\t6e6577\nfuture\tcompat\t4\t6e6577\n"
    ).unwrap();
    let queries = inspect::load_history_queries(&history).unwrap();
    let report = inspect::audit_history(ArchiveKind::Standby, &replica, &queries).unwrap();
    assert_eq!(report.journal_reads, 2);
    assert!(
        matches!(&report.rows[0].result, inspect::Observation::Read(read) if read.get(b"new") == Some(b"x".as_slice()))
    );
    assert!(matches!(
        &report.rows[2].result,
        inspect::Observation::Unavailable(_)
    ));
}

#[test]
fn seed_lists_missing_invalid_and_extra_chunks_and_refuses_install() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let package = fixture.path("package");
    let rejected = fixture.path("rejected");
    Primary::create(&primary_path, id("seeds")).unwrap();
    let mut main = Primary::open(&primary_path).unwrap();
    main.commit(vec![put(b"a", b"x"), put(b"b", b"y"), put(b"c", b"z")])
        .unwrap();
    seed::write(&package, main.snapshot(), 1).unwrap();
    fs::rename(package.join(seed::chunk_name(0)), package.join("extra")).unwrap();
    let valid_other_chunk = fs::read(package.join(seed::chunk_name(2))).unwrap();
    fs::write(package.join(seed::chunk_name(1)), valid_other_chunk).unwrap();
    let report = seed::check(&package).unwrap();
    assert_eq!(report.chunks[0], seed::ChunkState::Missing);
    assert!(matches!(report.chunks[1], seed::ChunkState::Invalid(_)));
    assert_eq!(report.chunks[2], seed::ChunkState::Verified);
    assert_eq!(report.extra, ["extra"]);
    assert!(Standby::create(&rejected, FollowerId::new("r").unwrap(), &package).is_err());
    assert!(!rejected.exists());
}

#[test]
fn rejects_gaps_in_both_paths_and_divergent_or_backward_receipts() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("package");
    let replica = fixture.path("replica");
    Primary::create(&source, id("gap")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    let initial = main.status().head;
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit(vec![put(b"a", b"one")]).unwrap();
    let second = main.commit(vec![put(b"a", b"two")]).unwrap();
    assert!(main.window(&initial, 3, 1).is_err());
    assert!(main.window(&second.point, 1, 1).is_err());
    assert_eq!(main.window(&initial, 2, 1).unwrap(), vec![first.clone()]);
    let follower = FollowerId::new("gap-reader").unwrap();
    Standby::create(&replica, follower.clone(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();
    // A batch beyond a missing predecessor is retained on disk but cannot join
    // the durable prefix until the gap is filled by the normal sync flow.
    assert!(node.receive(&second).unwrap());
    assert_eq!(node.progress().durable, initial);
    assert_eq!(node.held_batches(), 1);
    assert!(node.point(2).is_err());
    assert!(node.snapshot_at(2).is_err());
    // Re-sending the identical held batch is idempotent and stores nothing new.
    assert!(!node.receive(&second).unwrap());
    assert_eq!(node.held_batches(), 1);
    node.receive(&first).unwrap();
    assert_eq!(node.held_batches(), 0);
    assert_eq!(node.progress().durable, second.point);
    // A batch with the same LSN but a different chain identity conflicts.
    assert!(
        node.receive(&Batch::new(&initial, 0, vec![put(b"a", b"divergent")]).unwrap())
            .is_err()
    );
    // Same point identity with altered payload conflicts instead of replacing.
    let tampered = Batch {
        operations: vec![put(b"a", b"forged")],
        ..second.clone()
    };
    assert!(node.receive(&tampered).is_err());
    // The retained batch is untouched and the prefix applies cleanly.
    node.apply(1, &mut Fault::default()).unwrap();
    main.record_ack(node.progress().ack()).unwrap();
    assert!(
        main.record_ack(Ack {
            follower,
            durable: first.point,
            applied: initial.clone()
        })
        .is_err()
    );
    assert!(
        main.fence(Handoff::new(second.point, node.progress().follower, id("branch")).unwrap())
            .is_err()
    );
}

#[test]
fn interrupted_apply_is_durable_and_samples_keep_their_source_identity() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    let replica = fixture.path("replica");
    Primary::create(&source, id("clock")).unwrap();
    let mut main = Primary::open(&source).unwrap();
    seed::write(&package, main.snapshot(), 2).unwrap();
    let first = main.commit_at(10, vec![put(b"a", b"published")]).unwrap();
    let second = main.commit_at(20, vec![put(b"b", b"pending")]).unwrap();
    Standby::create(&replica, FollowerId::new("clock-reader").unwrap(), &package).unwrap();
    let mut node = Standby::open(&replica).unwrap();
    node.receive(&first).unwrap();
    node.receive(&second).unwrap();
    assert!(matches!(
        node.apply_at(2, 8, &mut Fault::returning(Stage::AfterApply)),
        Err(Error::Fault(_))
    ));
    drop(node);
    let node = Standby::open(&replica).unwrap();
    assert_eq!(node.progress().last_applied_ms, 8);
    assert_eq!(node.progress().pending(), 1);
    let sample = Sample {
        point: first.point.clone(),
        readable_ms: 8,
    };
    let assigned = inspect::attribute(
        &main,
        vec![
            sample.clone(),
            Sample {
                point: Point {
                    timeline: id("other"),
                    ..first.point.clone()
                },
                readable_ms: 50,
            },
            Sample {
                point: Point {
                    chain: codec::Digest(1),
                    ..first.point
                },
                readable_ms: 50,
            },
        ],
    )
    .unwrap();
    assert_eq!(
        assigned[0].status,
        AttributionStatus::Measured(Latency::ClockBehind { by_ms: 2 })
    );
    assert_eq!(assigned[1].status, AttributionStatus::WrongTimeline);
    assert_eq!(assigned[2].status, AttributionStatus::DifferentHistory);
    let text = format!(
        "RW-LATENCY-SAMPLES-v1\n{}\n",
        inspect::sample_record(&sample.point, sample.readable_ms)
    );
    assert_eq!(
        inspect::parse_samples(&mut Cursor::new(text)).unwrap(),
        vec![sample]
    );
}

#[test]
fn writer_lock_excludes_second_owner_and_releases_after_drop() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    Primary::create(&source, id("writer")).unwrap();
    let main = Primary::open(&source).unwrap();
    assert!(matches!(Primary::open(&source), Err(Error::Conflict(_))));
    drop(main);
    assert!(Primary::open(&source).is_ok());
}
