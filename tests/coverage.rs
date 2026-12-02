mod common;

use common::{Fixture, Service, id};
use replicaweir::{
    Error,
    fault::{Fault, Stage},
    inspect::{self, ArchiveKind, Comparison, PageRequest, Query},
    model::{Mutation, Point, Snapshot, TimelineId},
    standby::{Coverage, Standby},
    timeline::FollowerId,
    transport::WindowConfig,
};

fn set(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

// Coverage [b, d]: keys b and d are materialized, a and e are never visible.
fn interval() -> Coverage {
    Coverage::new(Some(b"b".to_vec()), Some(b"d".to_vec())).unwrap()
}

#[test]
fn scoped_standby_materializes_only_its_interval_from_seed_and_batches() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    replicaweir::primary::Primary::create(&primary_path, id("scoped")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    // Seed rows on both sides of the interval and inside it.
    src.commit(&[
        set(b"a", b"out-low"),
        set(b"b", b"in-low"),
        set(b"c", b"in-mid"),
        set(b"e", b"out-high"),
    ])
    .unwrap();
    src.export_seed(&package, 2).unwrap();
    let follower = FollowerId::new("scoped-reader").unwrap();
    Standby::create(&standby_path, follower.clone(), &package, &interval()).unwrap();

    // The installed seed already excludes uncovered rows but keeps the point.
    let opened = Standby::open(&standby_path).unwrap();
    assert_eq!(opened.coverage(), &interval());
    let seed_rows: Vec<_> = opened.snapshot().rows.keys().cloned().collect();
    assert_eq!(seed_rows, vec![b"b".to_vec(), b"c".to_vec()]);
    assert_eq!(opened.progress().base, opened.progress().applied);
    drop(opened);

    let read = Service::start("standby", &standby_path, &[]);
    let dst = read.client();
    // Batch 2 mixes covered and uncovered mutations.
    let mixed = src
        .commit(&[
            set(b"a", b"ignored"),
            set(b"b", b"low-updated"),
            Mutation::Delete(b"c".into()),
            set(b"e", b"ignored-too"),
        ])
        .unwrap();
    // Batch 3 misses the interval entirely; it must still move the frontier.
    let missed = src
        .commit(&[set(b"a", b"only-a"), set(b"e", b"only-e")])
        .unwrap();
    // Batch 4 touches only the upper boundary key.
    let edge = src.commit(&[set(b"d", b"edge")]).unwrap();

    let report = dst
        .sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();
    // Every batch was durably received and applied, even the fully missed one.
    assert_eq!(report.received, 3);
    assert_eq!(report.applied, 3);
    assert_eq!(report.progress.durable, edge.point);
    assert_eq!(report.progress.applied, edge.point);
    assert_eq!(report.progress.pending(), 0);
    assert_eq!(src.ack_status(&follower).unwrap().applied, edge.point);
    assert_eq!(src.ack_status(&follower).unwrap().durable, edge.point);

    // Only interval rows are materialized.
    let result = dst.read(&Query::new(None, None, None, 64).unwrap()).unwrap();
    assert_eq!(result.point, edge.point);
    let keys: Vec<_> = result.rows.iter().map(|(key, _)| key.clone()).collect();
    assert_eq!(keys, vec![b"b".to_vec(), b"d".to_vec()]);
    assert_eq!(result.get(b"b"), Some(b"low-updated".as_slice()));
    assert_eq!(result.get(b"d"), Some(b"edge".as_slice()));
    assert!(result.get(b"a").is_none());
    assert!(result.get(b"e").is_none());

    // A point lookup outside coverage is an explicit scope failure.
    let outside = Query::exact(None, b"a".to_vec()).unwrap();
    match dst.read(&outside) {
        Err(Error::Remote { code, message }) => {
            assert_eq!(code, "scope");
            assert!(message.contains("outside standby coverage"), "{message}");
        }
        other => panic!("expected scope error, got {other:?}"),
    }
    let above = Query::exact(None, b"e".to_vec()).unwrap();
    assert!(matches!(dst.read(&above), Err(Error::Remote { .. })));
    // Boundary keys remain readable.
    assert_eq!(
        dst.read(&Query::exact(None, b"b".to_vec()).unwrap())
            .unwrap()
            .get(b"b"),
        Some(b"low-updated".as_slice())
    );
    assert_eq!(
        dst.read(&Query::exact(None, b"d".to_vec()).unwrap())
            .unwrap()
            .get(b"d"),
        Some(b"edge".as_slice())
    );
    // A range overlapping only part of coverage returns the intersection.
    let partial = dst
        .read(&Query::new(None, Some(b"c".to_vec()), Some(b"z".to_vec()), 64).unwrap())
        .unwrap();
    assert_eq!(
        partial.rows.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
        vec![b"d".to_vec()]
    );
    // A range entirely above coverage is refused.
    let above_range = dst.read(&Query::new(None, Some(b"e".to_vec()), Some(b"z".to_vec()), 64).unwrap());
    assert!(matches!(above_range, Err(Error::Remote { code, .. }) if code == "scope"));
    // A range entirely below coverage is refused.
    let below = dst.read(&Query::new(None, None, Some(b"a".to_vec()), 64).unwrap());
    assert!(matches!(below, Err(Error::Remote { code, .. }) if code == "scope"));

    // Reconciliation must not count intentionally un-replicated rows.
    let comparison = inspect::compare_live(src, dst, 1).unwrap();
    match comparison {
        Comparison::Compared {
            changed,
            only_source,
            only_replica,
            ..
        } => {
            assert_eq!(changed, 0);
            assert_eq!(only_source, 0);
            assert_eq!(only_replica, 0);
        }
        other => panic!("expected clean comparison, got {other:?}"),
    }

    // Reopening keeps the original coverage and filtered materialization, and
    // historical replay at a prior point stays inside the interval.
    drop(read);
    drop(main);
    let reopened = Standby::open(&standby_path).unwrap();
    assert_eq!(reopened.coverage(), &interval());
    assert_eq!(reopened.progress().applied, edge.point);
    assert!(reopened.snapshot().rows.get(b"a".as_slice()).is_none());
    assert_eq!(
        reopened.snapshot().rows.get(b"b".as_slice()).unwrap(),
        b"low-updated"
    );
    let at_mixed = reopened.snapshot_at(mixed.point.lsn).unwrap();
    assert_eq!(at_mixed.point, mixed.point);
    assert!(at_mixed.rows.get(b"a".as_slice()).is_none());
    assert_eq!(at_mixed.rows.get(b"b".as_slice()).unwrap(), b"low-updated");
    assert!(at_mixed.rows.get(b"c".as_slice()).is_none());
    // At the fully-missed batch the point advanced but rows did not change.
    let at_missed = reopened.snapshot_at(missed.point.lsn).unwrap();
    assert_eq!(at_missed.point, missed.point);
    assert_eq!(at_missed.rows, at_mixed.rows);
}

#[test]
fn fully_missed_batches_keep_apply_and_ack_frontiers_contiguous() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    replicaweir::primary::Primary::create(&primary_path, id("frontier")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[set(b"z", b"seeded")]).unwrap();
    src.export_seed(&package, 1).unwrap();
    let follower = FollowerId::new("frontier-reader").unwrap();
    // Coverage around a key the source never writes. The seed row `z` and all
    // later writes on `a`, `q` fall outside it, so the materialized view stays
    // empty while the frontiers still advance.
    let coverage = Coverage::new(Some(b"l".to_vec()), Some(b"n".to_vec())).unwrap();
    Standby::create(&standby_path, follower.clone(), &package, &coverage).unwrap();
    let read = Service::start("standby", &standby_path, &[]);
    let dst = read.client();

    let first = src.commit(&[set(b"z", b"1")]).unwrap();
    let second = src.commit(&[set(b"a", b"2")]).unwrap();
    let third = src.commit(&[set(b"q", b"3")]).unwrap();
    // Apply one batch per sync round so each missed batch is observed alone.
    for batch in [&first, &second, &third] {
        let report = dst
            .sync_standby(main.address, WindowConfig::new(1).unwrap(), 1)
            .unwrap();
        assert_eq!(report.received, 1);
        assert_eq!(report.applied, 1);
        assert_eq!(report.progress.applied, batch.point);
        assert_eq!(report.progress.durable, batch.point);
    }
    let ack = src.ack_status(&follower).unwrap();
    assert_eq!(ack.applied, third.point);
    assert_eq!(ack.durable, third.point);
    // The materialized view stays empty even though three batches applied.
    let result = dst
        .read(&Query::new(None, None, None, 64).unwrap())
        .unwrap();
    assert!(result.rows.is_empty());
    assert_eq!(result.point, third.point);
    // No spurious differences: the source's only row sits outside coverage.
    assert!(matches!(
        inspect::compare_live(src, dst, 1).unwrap(),
        Comparison::Compared {
            changed: 0,
            only_source: 0,
            only_replica: 0,
            ..
        }
    ));
}

#[test]
fn offline_compare_and_disk_reads_respect_persisted_coverage() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    replicaweir::primary::Primary::create(&primary_path, id("offline")).unwrap();
    let mut primary = replicaweir::primary::Primary::open(&primary_path).unwrap();
    primary
        .commit(vec![
            set(b"a", b"outside"),
            set(b"b", b"inside-low"),
            set(b"c", b"inside-high"),
            set(b"e", b"outside-too"),
        ])
        .unwrap();
    replicaweir::seed::write(&package, primary.snapshot(), 2).unwrap();
    let later = primary
        .commit(vec![set(b"a", b"x"), set(b"b", b"low2"), set(b"d", b"in-d")])
        .unwrap();
    let coverage = Coverage::new(Some(b"b".to_vec()), Some(b"d".to_vec())).unwrap();
    Standby::create(&standby_path, FollowerId::new("off").unwrap(), &package, &coverage).unwrap();
    let mut standby = Standby::open(&standby_path).unwrap();
    standby.receive(&later).unwrap();
    standby
        .apply(1, &mut replicaweir::fault::Fault::default())
        .unwrap();
    drop(standby);
    drop(primary);

    // Offline compare restricts the full source view to the standby interval.
    let source = replicaweir::primary::Primary::open(&primary_path).unwrap();
    let replica = Standby::open(&standby_path).unwrap();
    let comparison = inspect::compare(&source, &replica, None).unwrap();
    match comparison {
        Comparison::Compared {
            changed,
            only_source,
            only_replica,
            ..
        } => {
            assert_eq!((changed, only_source, only_replica), (0, 0, 0));
        }
        other => panic!("{other:?}"),
    }
    drop(source);
    drop(replica);

    // Offline point read outside coverage fails with a scope error.
    let scoped = Standby::open(&standby_path).unwrap();
    let outside = Query::exact(None, b"a".to_vec()).unwrap();
    assert!(matches!(
        scoped.check_read(&outside),
        Err(Error::Scope(message)) if message.contains("outside standby coverage")
    ));
    let inside = Query::exact(None, b"d".to_vec()).unwrap();
    let answer = inside
        .read_from(scoped.snapshot(), |lsn| scoped.snapshot_at(lsn))
        .unwrap();
    assert_eq!(answer.get(b"d"), Some(b"in-d".as_slice()));
}

#[test]
fn invalid_coverage_bounds_are_rejected_and_open_bounds_supported() {
    let fixture = Fixture::new();
    assert!(Coverage::new(Some(b"z".to_vec()), Some(b"a".to_vec())).is_err());
    // Empty key is not a legal key.
    assert!(Coverage::new(Some(Vec::new()), None).is_err());
    // One-sided bounds are allowed.
    assert!(Coverage::new(Some(b"a".to_vec()), None).is_ok());
    assert!(Coverage::new(None, Some(b"z".to_vec())).is_ok());
    let coverage = Coverage::new(Some(b"b".to_vec()), Some(b"d".to_vec())).unwrap();
    assert!(!coverage.contains(b"a"));
    assert!(coverage.contains(b"b"));
    assert!(coverage.contains(b"c"));
    assert!(coverage.contains(b"d"));
    assert!(!coverage.contains(b"e"));
    // Round trip through the v1 on-disk record format (create publishes a
    // file, read_file opens an explicit record).
    let dir = fixture.path("records");
    std::fs::create_dir(&dir).unwrap();
    let record = dir.join("coverage.v1");
    coverage.create(&dir).unwrap();
    assert_eq!(Coverage::read_file(&record).unwrap(), coverage);
    let full_dir = fixture.path("full-records");
    std::fs::create_dir(&full_dir).unwrap();
    let full_record = full_dir.join("coverage.v1");
    Coverage::full().create(&full_dir).unwrap();
    assert_eq!(Coverage::read_file(&full_record).unwrap(), Coverage::full());
    assert!(Coverage::full().is_full());
    assert!(!coverage.is_full());
}

#[test]
fn scoped_apply_fault_reopens_with_filtered_rows_and_archive_still_counts_batches() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    replicaweir::primary::Primary::create(&primary_path, id("faultscope")).unwrap();
    let mut primary = replicaweir::primary::Primary::open(&primary_path).unwrap();
    primary.commit(vec![set(b"a", b"out"), set(b"b", b"in")]).unwrap();
    replicaweir::seed::write(&package, primary.snapshot(), 2).unwrap();
    let first = primary
        .commit(vec![set(b"b", b"in2"), set(b"e", b"out2")])
        .unwrap();
    let second = primary.commit(vec![set(b"c", b"in3")]).unwrap();
    let coverage = Coverage::new(Some(b"b".to_vec()), Some(b"d".to_vec())).unwrap();
    Standby::create(&standby_path, FollowerId::new("fs").unwrap(), &package, &coverage).unwrap();
    let mut standby = Standby::open(&standby_path).unwrap();
    standby.receive(&first).unwrap();
    standby.receive(&second).unwrap();
    // Interrupt after the first apply; the applied point must be durable.
    let result = standby.apply_at(2, 7, &mut Fault::returning(Stage::AfterApply));
    assert!(matches!(result, Err(Error::Fault(_))));
    drop(standby);
    drop(primary);

    let reopened = Standby::open(&standby_path).unwrap();
    assert_eq!(reopened.progress().applied, first.point);
    assert_eq!(reopened.progress().durable, second.point);
    assert_eq!(reopened.snapshot().rows.get(b"b".as_slice()).unwrap(), b"in2");
    assert!(reopened.snapshot().rows.get(b"e".as_slice()).is_none());
    // Finish applying; the second batch lands inside coverage.
    drop(reopened);
    let mut standby = Standby::open(&standby_path).unwrap();
    assert_eq!(standby.apply(2, &mut Fault::default()).unwrap(), 1);
    assert_eq!(standby.snapshot().rows.get(b"c".as_slice()).unwrap(), b"in3");

    // Archive verification still accounts for every durable batch (both),
    // while reporting only the materialized in-coverage row count.
    drop(standby);
    let report = inspect::verify_archive(ArchiveKind::Standby, &standby_path, None).unwrap();
    assert_eq!(report.checked, 2);
    assert_eq!(report.visible, second.point);
    let node = Standby::open(&standby_path).unwrap();
    assert_eq!(report.rows, node.snapshot().rows.len());
    assert_eq!(report.row_digest, node.snapshot().row_digest());
}

#[test]
fn scoped_audit_reads_marks_out_of_coverage_queries_unavailable() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    let queries = fixture.path("queries.tsv");
    replicaweir::primary::Primary::create(&primary_path, id("audit")).unwrap();
    let mut primary = replicaweir::primary::Primary::open(&primary_path).unwrap();
    replicaweir::seed::write(&package, primary.snapshot(), 2).unwrap();
    let batch = primary.commit(vec![set(b"a", b"x"), set(b"b", b"y")]).unwrap();
    let coverage = Coverage::new(Some(b"b".to_vec()), Some(b"c".to_vec())).unwrap();
    Standby::create(&standby_path, FollowerId::new("au").unwrap(), &package, &coverage).unwrap();
    let mut standby = Standby::open(&standby_path).unwrap();
    standby.receive(&batch).unwrap();
    standby.apply(1, &mut Fault::default()).unwrap();
    drop(standby);
    drop(primary);

    std::fs::write(
        &queries,
        "RW-HISTORY-QUERIES-v1\ninside\taudit\t1\t62\noutside\taudit\t1\t61\n",
    )
    .unwrap();
    let loaded = inspect::load_history_queries(&queries).unwrap();
    let audit = inspect::audit_history(ArchiveKind::Standby, &standby_path, &loaded).unwrap();
    assert_eq!(audit.rows.len(), 2);
    assert!(matches!(
        &audit.rows[0].result,
        inspect::Observation::Read(read) if read.get(b"b") == Some(b"y".as_slice())
    ));
    match &audit.rows[1].result {
        inspect::Observation::Unavailable(reason) => {
            assert!(reason.contains("outside standby coverage"), "{reason}");
        }
        other => panic!("expected unavailable, got {other:?}"),
    }
}

#[test]
fn bounded_page_request_walks_the_interval_and_terminates_at_upper_key() {
    let timeline = TimelineId::new("pages").unwrap();
    let mut rows = replicaweir::model::Rows::new();
    for (key, value) in [
        (b"a".to_vec(), b"1".to_vec()),
        (b"b".to_vec(), b"2".to_vec()),
        (b"c".to_vec(), b"3".to_vec()),
        (b"d".to_vec(), b"4".to_vec()),
        (b"e".to_vec(), b"5".to_vec()),
    ] {
        rows.insert(key, value);
    }
    let point = Point::origin(timeline);
    let view = Snapshot { point: point.clone(), rows };

    // Page over coverage b..=d with a page size of one, including the case
    // where the cursor lands exactly on the upper key (must yield an empty
    // final page, not an error).
    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let request = PageRequest::bounded(
            point.clone(),
            cursor.clone(),
            1,
            Some(b"b".to_vec()),
            Some(b"d".to_vec()),
        )
        .unwrap();
        let page = request
            .read_bounded(&view, Some(b"b"), Some(b"d"))
            .unwrap();
        assert!(page.data.len() <= 1);
        if let Some((key, _)) = page.data.last() {
            seen.push(key.clone());
            cursor = Some(key.clone());
        }
        if !page.more {
            // One more request with the cursor at the last key must be empty.
            let terminal = PageRequest::bounded(
                point.clone(),
                cursor.clone(),
                1,
                Some(b"b".to_vec()),
                Some(b"d".to_vec()),
            )
            .unwrap();
            let last = terminal
                .read_bounded(&view, Some(b"b"), Some(b"d"))
                .unwrap();
            assert!(last.data.is_empty());
            assert!(!last.more);
            break;
        }
    }
    assert_eq!(
        seen,
        vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    );

    // A lower bound without a cursor starts at the lower bound inclusively.
    let first = PageRequest::bounded(
        point.clone(),
        None,
        10,
        Some(b"c".to_vec()),
        Some(b"d".to_vec()),
    )
    .unwrap();
    let head = first.read_bounded(&view, Some(b"c"), Some(b"d")).unwrap();
    assert_eq!(
        head.data.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
        vec![b"c".to_vec(), b"d".to_vec()]
    );

    // Invalid interval ordering is rejected.
    assert!(
        PageRequest::bounded(point, None, 1, Some(b"d".to_vec()), Some(b"b".to_vec())).is_err()
    );
}
