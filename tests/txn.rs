mod common;

use common::{Fixture, Service, id, ok, path};
use replicaweir::{
    Error,
    inspect::Query,
    model::Mutation,
    primary::{Primary, ack::Ack},
    seed,
    standby::Standby,
    timeline::{FollowerId, Handoff},
    transport::WindowConfig,
    txn::{DecisionKind, Prepare, SideLog, SidePoint, SideRecord, TxnId, write_set_digest},
};
use std::fs;

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

fn delete(key: &[u8]) -> Mutation {
    Mutation::Delete(key.into())
}

fn txid(value: &str) -> TxnId {
    TxnId::new(value).unwrap()
}

// --- Core primary semantics -------------------------------------------------

#[test]
fn prepared_writes_are_invisible_until_commit_and_atomic_afterward() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();

    primary.commit(vec![put(b"k1", b"base")]).unwrap();
    let prepare = primary
        .prepare(txid("order-7"), vec![put(b"k2", b"v2"), delete(b"k1")])
        .unwrap();
    assert_eq!(prepare.seq, 1);

    // While open, neither the live snapshot nor any historical read sees it.
    assert!(!primary.snapshot().rows.contains_key(b"k2".as_slice()));
    assert!(primary.snapshot().rows.contains_key(b"k1".as_slice()));

    let decision = primary
        .commit_prepared(&txid("order-7"), Some(prepare.digest))
        .unwrap();
    assert_eq!(decision.kind, DecisionKind::Commit);
    // The whole write-set appears together in one WAL batch.
    assert!(primary.snapshot().rows.get(b"k2".as_slice()).is_some());
    assert!(!primary.snapshot().rows.contains_key(b"k1".as_slice()));
    let point = decision.committed_point().unwrap();
    let batch = primary.batch(point.lsn).unwrap();
    assert_eq!(batch.point, point);
    assert_eq!(batch.operations.len(), 2);
    assert!(batch.transaction.is_some());

    // Reopen: decision and write-set survive, still a single batch.
    drop(primary);
    let reopened = Primary::open(&root).unwrap();
    assert_eq!(reopened.snapshot().point, point);
    assert_eq!(
        reopened.snapshot().rows.get(b"k2".as_slice()).map(Vec::as_slice),
        Some(b"v2".as_slice())
    );
    assert!(!reopened.snapshot().rows.contains_key(b"k1".as_slice()));
}

#[test]
fn aborted_write_set_never_becomes_visible_and_survives_reopen() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let prepare = primary
        .prepare(txid("drop-me"), vec![put(b"x", b"ghost")])
        .unwrap();
    let head_before = primary.status().head.clone();

    let decision = primary
        .abort_prepared(&txid("drop-me"), Some(prepare.digest))
        .unwrap();
    assert_eq!(decision.kind, DecisionKind::Abort);
    // No WAL movement, no visible row.
    assert_eq!(primary.status().head, head_before);
    assert!(!primary.snapshot().rows.contains_key(b"x".as_slice()));

    drop(primary);
    let reopened = Primary::open(&root).unwrap();
    assert!(!reopened.snapshot().rows.contains_key(b"x".as_slice()));
    assert_eq!(reopened.status().head, head_before);
    assert_eq!(reopened.status().open_prepares, 0);
}

#[test]
fn one_transaction_gets_one_terminal_state_and_retries_return_it() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let prepare = primary
        .prepare(txid("once"), vec![put(b"a", b"1")])
        .unwrap();

    let first = primary
        .commit_prepared(&txid("once"), Some(prepare.digest))
        .unwrap();
    // Same-content retry returns the original decision.
    let again = primary
        .commit_prepared(&txid("once"), Some(prepare.digest))
        .unwrap();
    assert_eq!(first, again);

    // The opposite decision on the same identity is a conflict.
    assert!(matches!(
        primary.abort_prepared(&txid("once"), Some(prepare.digest)),
        Err(Error::Conflict(_))
    ));
    // A different write-set cannot occupy the identity.
    let other_digest = write_set_digest(&id("main"), &txid("once"), &[put(b"a", b"2")]);
    assert!(matches!(
        primary.commit_prepared(&txid("once"), Some(other_digest)),
        Err(Error::Conflict(_))
    ));
}

#[test]
fn conflicting_write_set_cannot_reuse_an_identity() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let original = primary
        .prepare(txid("bound"), vec![put(b"k", b"v1")])
        .unwrap();
    // Retrying the prepare with another write-set on the same id fails.
    let conflict = primary.prepare(txid("bound"), vec![put(b"k", b"v2")]);
    assert!(matches!(conflict, Err(Error::Conflict(_))));    // Identical retry is idempotent and returns the stored prepare.
    let retried = primary
        .prepare(txid("bound"), vec![put(b"k", b"v1")])
        .unwrap();
    assert_eq!(retried, original);
}

#[test]
fn unknown_transaction_decisions_are_rejected() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    assert!(matches!(
        primary.commit_prepared(&txid("ghost"), None),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        primary.abort_prepared(&txid("ghost"), None),
        Err(Error::Conflict(_))
    ));
}

// --- Side log integrity -----------------------------------------------------

#[test]
fn side_log_chain_is_strict_and_records_round_trip() {
    let fixture = Fixture::new();
    let dir = fixture.path("side");
    SideLog::create(&dir).unwrap();
    let mut log = SideLog::open(&dir).unwrap();
    assert_eq!(log.head(), SidePoint::default());

    let p1 = Prepare::new(
        1,
        log.head().chain,
        txid("t1"),
        id("main"),
        vec![put(b"a", b"1")],
    )
    .unwrap();
    log.append(&SideRecord::Prepare(p1.clone())).unwrap();
    let p2 = Prepare::new(
        2,
        log.head().chain,
        txid("t2"),
        id("main"),
        vec![put(b"b", b"2")],
    )
    .unwrap();
    log.append(&SideRecord::Prepare(p2)).unwrap();

    // Out-of-order append is refused.
    let out_of_order = Prepare::new(
        9,
        log.head().chain,
        txid("t9"),
        id("main"),
        vec![put(b"c", b"9")],
    )
    .unwrap();
    assert!(log.append(&SideRecord::Prepare(out_of_order)).is_err());

    // Window reads respect the credit and cursor.
    let window = log.between(&SidePoint::default(), 1).unwrap();
    assert_eq!(window.len(), 1);
    let full = log.all_records().unwrap();
    assert_eq!(full.len(), 2);
    assert!(log.verify(&log.head()).is_ok());
    assert!(matches!(
        log.verify(&SidePoint { seq: 1, chain: p1.chain }),
        Ok(())
    ));
    let bad = SidePoint { seq: 1, chain: replicaweir::codec::Digest(7) };
    assert!(log.verify(&bad).is_err());
}

#[test]
fn prepare_shell_is_distinct_and_blocks_completion() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let full = primary
        .prepare(txid("shelled"), vec![put(b"k", b"v")])
        .unwrap();
    // A shell keeps the identity/digest but drops the operations.
    let shell = replicaweir::txn::Prepare::new_shell(
        full.seq,
        full.previous,
        full.txid.clone(),
        full.timeline.clone(),
        full.digest,
    )
    .unwrap();
    assert!(shell.shell);
    assert!(shell.operations.is_empty());
    assert_ne!(shell.encode(), full.encode());

    let registry = replicaweir::txn::Registry::replay(&[SideRecord::Prepare(shell)]).unwrap();
    assert!(matches!(registry.require_complete(), Err(Error::Corrupt(_))));
}

// --- Replication and handoff ------------------------------------------------

#[test]
fn standby_replicates_prepares_and_keeps_them_invisible() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("seed");
    Primary::create(&primary_path, id("main")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[put(b"base", b"row")]).unwrap();
    src.export_seed(&package, 4).unwrap();
    Standby::create(&standby_path, FollowerId::new("rep").unwrap(), &package).unwrap();
    let replica = Service::start("standby", &standby_path, &[]);
    let dst = replica.client();

    // Prepare on the source, then sync it to the standby.
    let prepare = src.prepare(&txid("px"), &[put(b"secret", b"hidden")]).unwrap();
    let report = dst
        .sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();
    assert!(report.side_received >= 1);
    assert_eq!(report.progress.side.seq, prepare.seq);
    assert_eq!(report.progress.open_prepares, 1);

    // The prepared write is invisible on both nodes.
    let query = Query::exact(None, b"secret".into()).unwrap();
    assert_eq!(dst.read(&query).unwrap().get(b"secret"), None);
    assert_eq!(src.read(&query).unwrap().get(b"secret"), None);

    // Commit on the source and sync the decision plus its batch.
    let decision = src.commit_txn(&txid("px"), Some(prepare.digest)).unwrap();
    let report = dst
        .sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();
    assert_eq!(report.progress.open_prepares, 0);
    assert_eq!(
        dst.read(&query).unwrap().get(b"secret"),
        Some(b"hidden".as_slice())
    );
    assert_eq!(decision.kind, DecisionKind::Commit);
}

#[test]
fn aborted_prepare_replicates_and_never_appears_on_standby() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("seed");
    Primary::create(&primary_path, id("main")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.export_seed(&package, 4).unwrap();
    Standby::create(&standby_path, FollowerId::new("rep").unwrap(), &package).unwrap();
    let replica = Service::start("standby", &standby_path, &[]);
    let dst = replica.client();

    let prepare = src.prepare(&txid("ax"), &[put(b"gone", b"x")]).unwrap();
    dst.sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();
    let decision = src.abort_txn(&txid("ax"), Some(prepare.digest)).unwrap();
    assert_eq!(decision.kind, DecisionKind::Abort);
    dst.sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();

    let query = Query::exact(None, b"gone".into()).unwrap();
    assert_eq!(dst.read(&query).unwrap().get(b"gone"), None);
    // The standby registry records the abort, with nothing open.
    assert_eq!(dst.standby_status().unwrap().open_prepares, 0);
}

#[test]
fn handoff_carries_open_prepare_and_new_primary_decides_it() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("seed");
    Primary::create(&primary_path, id("parent")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[put(b"a", b"1")]).unwrap();
    src.export_seed(&package, 4).unwrap();
    let follower = FollowerId::new("handoff-reader").unwrap();
    Standby::create(&standby_path, follower.clone(), &package).unwrap();
    let replica = Service::start("standby", &standby_path, &[]);
    let dst = replica.client();

    // An open prepare exists before the handoff.
    let prepare = src
        .prepare(&txid("carry-over"), &[put(b"new", b"after-fork")])
        .unwrap();
    dst.sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
        .unwrap();

    // Catch the standby fully up to the source head including the side log.
    let head = src.primary_status().unwrap().head;
    let mut progress = dst.standby_status().unwrap();
    while progress.durable != head || progress.applied != head || progress.side != src.primary_status().unwrap().side {
        dst.sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
            .unwrap();
        progress = dst.standby_status().unwrap();
    }
    src.acknowledge(&progress.ack()).unwrap();
    drop(replica);

    let grant = Handoff::new(head, follower, id("child")).unwrap();
    let receipt = fixture.path("handoff.v1");
    fs::write(&receipt, src.fence(&grant).unwrap().encode()).unwrap();
    ok(&[
        "promote",
        path(&standby_path),
        &main.address.to_string(),
        path(&receipt),
    ]);

    // The promoted primary inherits the open prepare and can decide it.
    let new_main = Service::start("primary", &standby_path, &[]);
    let child = new_main.client();
    let (inherited, decision) = child.txn_status(&txid("carry-over")).unwrap();
    assert!(decision.is_none());
    assert_eq!(inherited.digest, prepare.digest);
    let committed = child
        .commit_txn(&txid("carry-over"), Some(prepare.digest))
        .unwrap();
    assert_eq!(committed.kind, DecisionKind::Commit);
    let query = Query::exact(None, b"new".into()).unwrap();
    assert_eq!(
        child.read(&query).unwrap().get(b"new"),
        Some(b"after-fork".as_slice())
    );
}

#[test]
fn standby_with_shell_only_prepare_cannot_be_promoted() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("seed");
    Primary::create(&primary_path, id("parent")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.commit(&[put(b"a", b"1")]).unwrap();
    src.export_seed(&package, 4).unwrap();
    let follower = FollowerId::new("shell-reader").unwrap();
    Standby::create(&standby_path, follower.clone(), &package).unwrap();

    // Prepare, sync, then strip the write-set payload on disk to simulate a
    // replica that holds only the prepare shell.
    let prepare = src
        .prepare(&txid("shell-only"), &[put(b"k", b"v")])
        .unwrap();
    {
        let replica = Service::start("standby", &standby_path, &[]);
        replica
            .client()
            .sync_standby(main.address, WindowConfig::new(4).unwrap(), 4)
            .unwrap();
    }
    let side_file = standby_path
        .join("txn")
        .join(format!("{:020}.txn", prepare.seq));
    let shell = replicaweir::txn::Prepare::new_shell(
        prepare.seq,
        prepare.previous,
        prepare.txid.clone(),
        prepare.timeline.clone(),
        prepare.digest,
    )
    .unwrap();
    fs::write(&side_file, shell.encode()).unwrap();

    // Reopen must detect the incomplete write-set and refuse service.
    assert!(matches!(Standby::open(&standby_path), Err(Error::Corrupt(_))));
}

// --- Retention, seeds and ordinary commits ----------------------------------

#[test]
fn seed_at_a_retained_point_carries_unresolved_write_sets() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let package = fixture.path("seed");
    let replica = fixture.path("replica");
    Primary::create(&source, id("main")).unwrap();
    let mut primary = Primary::open(&source).unwrap();
    primary.commit(vec![put(b"row", b"visible")]).unwrap();
    let prepare = primary
        .prepare(txid("seeded-open"), vec![put(b"later", b"pending")])
        .unwrap();

    // A seed taken while the transaction is open must bundle its write-set.
    seed::write_with_side(
        &package,
        primary.snapshot(),
        4,
        &primary.side_records().unwrap(),
    )
    .unwrap();
    let manifest = seed::manifest(&package).unwrap();
    assert_eq!(manifest.transactions.len(), 1);
    assert_eq!(manifest.side.seq, prepare.seq);
    let report = seed::check(&package).unwrap();
    assert!(report.complete(), "seed with side records must verify");

    // A standby bootstrapped from that seed owns the full prepare.
    Standby::create(&replica, FollowerId::new("seeded").unwrap(), &package).unwrap();
    let standby = Standby::open(&replica).unwrap();
    assert_eq!(standby.progress().open_prepares, 1);
    assert_eq!(standby.side_head().seq, prepare.seq);
}

#[test]
fn ordinary_commits_are_never_misread_as_prepares() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    // Plain commits have no transaction marker and live only in the WAL.
    let plain = primary.commit(vec![put(b"plain", b"1")]).unwrap();
    assert!(plain.transaction.is_none());
    let stored = primary.batch(plain.point.lsn).unwrap();
    assert!(stored.transaction.is_none());
    // The side log stays empty.
    assert_eq!(primary.side_head(), SidePoint::default());
    assert!(primary.side_records().unwrap().is_empty());

    // A prepared commit is distinguishable from the ordinary batch.
    let prepare = primary
        .prepare(txid("marked"), vec![put(b"marked", b"2")])
        .unwrap();
    let decision = primary
        .commit_prepared(&txid("marked"), Some(prepare.digest))
        .unwrap();
    let committed = primary.batch(decision.committed_point().unwrap().lsn).unwrap();
    assert!(committed.transaction.is_some());
    assert_ne!(committed.encode(), stored.encode());
}

#[test]
fn restart_preserves_every_open_prepare_after_log_recycling_style_reopen() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    for index in 0..4u8 {
        primary
            .prepare(
                txid(&format!("open-{index}")),
                vec![put(&[index], b"pending")],
            )
            .unwrap();
    }
    primary.commit(vec![put(b"stable", b"yes")]).unwrap();
    let open = primary.status().open_prepares;
    assert_eq!(open, 4);
    let side_head = primary.side_head();
    drop(primary);

    let reopened = Primary::open(&root).unwrap();
    assert_eq!(reopened.status().open_prepares, 4);
    assert_eq!(reopened.side_head(), side_head);
    // Every open prepare can still reach a distinct terminal decision.
    for index in 0..4u8 {
        let id = txid(&format!("open-{index}"));
        let entry = reopened.transaction(&id).unwrap();
        assert!(entry.decision.is_none());
        assert!(!entry.prepare.shell);
    }
}

#[test]
fn durable_decision_rolls_forward_when_its_wal_batch_was_lost() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let prepare = primary
        .prepare(txid("recover"), vec![put(b"k", b"v")])
        .unwrap();
    let decision = primary
        .commit_prepared(&txid("recover"), Some(prepare.digest))
        .unwrap();
    let expected_point = decision.committed_point().unwrap();
    drop(primary);

    // Simulate a crash that lost the newest WAL batch while the decision in
    // the side log survived.
    let wal_file = root
        .join("wal")
        .join(format!("{:020}.batch", expected_point.lsn));
    fs::remove_file(wal_file).unwrap();

    // Reopen rolls the durable decision forward to its exact original point.
    let reopened = Primary::open(&root).unwrap();
    assert_eq!(reopened.snapshot().point, expected_point);
    assert_eq!(
        reopened.snapshot().rows.get(b"k".as_slice()).map(Vec::as_slice),
        Some(b"v".as_slice())
    );
    // A second reopen is idempotent and does not duplicate the batch.
    drop(reopened);
    let again = Primary::open(&root).unwrap();
    assert_eq!(again.snapshot().point, expected_point);
    assert_eq!(again.status().open_prepares, 0);
}

#[test]
fn prepare_with_empty_operations_is_rejected() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    // A prepared transaction needs at least one mutation, like a normal batch.
    assert!(matches!(
        primary.prepare(txid("empty"), vec![]),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn fence_requires_the_follower_to_hold_the_full_side_frontier() {
    let fixture = Fixture::new();
    let root = fixture.path("primary");
    Primary::create(&root, id("main")).unwrap();
    let mut primary = Primary::open(&root).unwrap();
    let head = primary.commit(vec![put(b"a", b"1")]).unwrap().point;
    // A prepare advances the side log but not the WAL head.
    let prepare = primary
        .prepare(txid("open"), vec![put(b"b", b"2")])
        .unwrap();
    let follower = FollowerId::new("f").unwrap();
    // ACK that fully catches the WAL but lags on the side frontier.
    let lagging = Ack {
        follower: follower.clone(),
        durable: head.clone(),
        applied: head.clone(),
        side: SidePoint::default(),
    };
    primary.record_ack(lagging).unwrap();
    let grant = Handoff::new(head.clone(), follower.clone(), id("child")).unwrap();
    assert!(matches!(primary.fence(grant), Err(Error::Conflict(_))));

    // Once the ACK includes the complete side frontier, the fence is accepted.
    let anchor = primary.status().head.clone();
    primary
        .record_ack(Ack {
            follower: follower.clone(),
            durable: anchor.clone(),
            applied: anchor.clone(),
            side: SidePoint {
                seq: prepare.seq,
                chain: prepare.chain,
            },
        })
        .unwrap();
    let grant = Handoff::new(anchor, follower, id("child")).unwrap();
    assert!(primary.fence(grant).is_ok());
}

#[test]
fn side_records_reject_gaps_and_chain_breaks_on_delivery() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("seed");
    Primary::create(&primary_path, id("main")).unwrap();
    let main = Service::start("primary", &primary_path, &[]);
    let src = main.client();
    src.export_seed(&package, 4).unwrap();
    Standby::create(&standby_path, FollowerId::new("rep").unwrap(), &package).unwrap();
    let replica = Service::start("standby", &standby_path, &[]);
    let dst = replica.client();

    // Two prepares on the source; deliver only the second to the standby.
    src.prepare(&txid("a"), &[put(b"a", b"1")]).unwrap();
    src.prepare(&txid("b"), &[put(b"b", b"2")]).unwrap();
    let (_, mut records) = src.side_window(&SidePoint::default()).unwrap();
    assert_eq!(records.len(), 2);
    let second = records.pop().unwrap();
    // Delivering sequence 2 before sequence 1 must be rejected as a gap.
    assert!(matches!(
        dst.deliver_side(&[second]),
        Err(Error::Remote { code, .. }) if code == "conflict"
    ));
    // The standby frontier stays at the origin after the rejected delivery.
    assert_eq!(dst.standby_status().unwrap().side, SidePoint::default());
}
