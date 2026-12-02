mod common;

use common::{Fixture, Service, id, ok, path, run};
use replicaweir::{
    Error, codec,
    fault::Fault,
    inspect::{self, Comparison, Query},
    model::{Mutation, Point, Snapshot},
    primary::Primary,
    seed,
    standby::Standby,
    timeline::{FollowerId, Handoff, SwitchPhase},
    transport::WindowConfig,
};
use std::path::PathBuf;

fn set(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.into(), value.into())
}

/// A complete planned-handoff topology: fenced parent `main` at anchor LSN 3,
/// promoted `reader-a` serving child timeline `child-line`, and a child batch
/// already committed at LSN 4.
struct Topo {
    source: Service,
    new_main: Service,
    saddr: String,
    naddr: String,
    seed: PathBuf,
    cfg: PathBuf,
    receipt: PathBuf,
    anchor: Point,
    child: replicaweir::model::TimelineId,
    child_point: Point,
}

impl Topo {
    fn build(fixture: &Fixture) -> Self {
        let source_root = fixture.path("source");
        let seed = fixture.path("seed");
        let a_root = fixture.path("replica-a");
        let cfg = fixture.path("window.v1");
        let receipt = fixture.path("handoff.v1");
        let parent = id("main");
        let child = id("child-line");

        Primary::create(&source_root, parent.clone()).unwrap();
        let source = Service::start("primary", &source_root, &[]);
        let saddr = source.address.to_string();
        let src = source.client();
        let first = src.commit(&[set(b"a", b"old")]).unwrap();
        assert_eq!(first.point.lsn, 1);
        src.export_seed(&seed, 1).unwrap();
        src.commit(&[set(b"a", b"v2"), set(b"b", b"base")]).unwrap();
        src.commit(&[set(b"c", b"later")]).unwrap();
        let anchor = src.primary_status().unwrap().head;
        assert_eq!(anchor.timeline, parent);
        assert_eq!(anchor.lsn, 3);

        WindowConfig::new(2).unwrap().write(&cfg).unwrap();

        Standby::create(&a_root, FollowerId::new("reader-a").unwrap(), &seed).unwrap();
        ok(&["pull-disk", path(&a_root), &saddr, path(&cfg), "3"]);

        let parent_name = anchor.timeline.to_string();
        let lsn = anchor.lsn.to_string();
        let chain = anchor.chain.to_string();
        ok(&[
            "fence",
            &saddr,
            "reader-a",
            &child.to_string(),
            &parent_name,
            &lsn,
            &chain,
            path(&receipt),
        ]);
        ok(&["promote", path(&a_root), &saddr, path(&receipt)]);

        let new_main = Service::start("primary", &a_root, &[]);
        let naddr = new_main.address.to_string();
        let child_batch = new_main.client().commit(&[set(b"e", b"child")]).unwrap();
        assert_eq!(child_batch.point.timeline, child);
        assert_eq!(child_batch.point.lsn, anchor.lsn + 1);

        Self {
            source,
            new_main,
            saddr,
            naddr,
            seed,
            cfg,
            receipt,
            anchor,
            child,
            child_point: child_batch.point,
        }
    }

    fn grant(&self) -> Handoff {
        Handoff::new(
            self.anchor.clone(),
            FollowerId::new("reader-a").unwrap(),
            self.child.clone(),
        )
        .unwrap()
    }

    fn fork_base(&self) -> Point {
        self.grant().lineage().unwrap().base()
    }

    /// Create a fresh standby from the shared seed and catch it up to the
    /// parent anchor through the old source (which stays readable/fence).
    fn switcher(&self, fixture: &Fixture, name: &str, follower: &str) -> PathBuf {
        let root = fixture.path(name);
        Standby::create(&root, FollowerId::new(follower).unwrap(), &self.seed).unwrap();
        ok(&[
            "pull-disk",
            path(&root),
            &self.source.address.to_string(),
            path(&self.cfg),
            "3",
        ]);
        let node = Standby::open(&root).unwrap();
        assert_eq!(node.progress().durable, self.anchor);
        assert_eq!(node.progress().applied, self.anchor);
        drop(node);
        root
    }
}

#[test]
fn library_gate_rejects_crossed_fork_same_lsn_other_chain_and_row_mismatch() {
    let fixture = Fixture::new();
    let source = fixture.path("source");
    let seed_at_head = fixture.path("seed-head");
    let seed_empty = fixture.path("seed-empty");
    let replica = fixture.path("replica");
    let behind = fixture.path("behind");
    let parent = id("gate");

    Primary::create(&source, parent.clone()).unwrap();
    let mut main = Primary::open(&source).unwrap();
    let first = main.commit(vec![set(b"a", b"1")]).unwrap();
    let second = main.commit(vec![set(b"a", b"2")]).unwrap();
    let third = main.commit(vec![set(b"a", b"3")]).unwrap();
    seed::write(&seed_at_head, main.snapshot(), 1).unwrap();
    seed::write(&seed_empty, &Snapshot::empty(parent.clone()), 1).unwrap();
    drop(main);

    let follower = FollowerId::new("gate-reader").unwrap();
    Standby::create(&replica, follower.clone(), &seed_at_head).unwrap();
    let mut node = Standby::open(&replica).unwrap();
    assert_eq!(node.progress().durable, third.point);
    let local_rows = node.snapshot().rows.len();
    let local_digest = node.snapshot().row_digest();

    // Crossing the fork point: the grant anchors at LSN 2 while the local
    // continuous receipt is already at LSN 3.
    let crossed = Handoff::new(second.point.clone(), follower.clone(), id("child-cross")).unwrap();
    let error = node
        .retarget(&crossed, local_rows, local_digest, &mut Fault::default())
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)), "{error:?}");
    assert!(error.to_string().contains("crossed the fork"), "{error}");
    assert!(!replica.join("switch.v1").exists());

    // Same LSN, different chain at the named parent anchor.
    let divergent_anchor = Point {
        timeline: parent.clone(),
        lsn: 3,
        chain: codec::Digest(0x0123_4567_89ab_cdef),
    };
    let divergent =
        Handoff::new(divergent_anchor, follower.clone(), id("child-divergent")).unwrap();
    let error = node
        .retarget(&divergent, local_rows, local_digest, &mut Fault::default())
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)), "{error:?}");
    assert!(error.to_string().contains("different chain"), "{error}");
    assert!(!replica.join("switch.v1").exists());

    // Rows disagree with the claimed child base even though the anchor matches.
    let ok_grant = Handoff::new(third.point.clone(), follower.clone(), id("child-ok")).unwrap();
    let error = node
        .retarget(&ok_grant, 1, codec::Digest(1), &mut Fault::default())
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)), "{error:?}");
    assert!(
        error.to_string().contains("do not match the child base"),
        "{error}"
    );
    assert!(!replica.join("switch.v1").exists());

    // A node with durable at the anchor but applied behind it is rejected.
    Standby::create(
        &behind,
        FollowerId::new("behind-reader").unwrap(),
        &seed_empty,
    )
    .unwrap();
    let mut lagging = Standby::open(&behind).unwrap();
    lagging.receive(&first).unwrap();
    lagging.receive(&second).unwrap();
    lagging.receive(&third).unwrap();
    lagging.apply(2, &mut Fault::default()).unwrap();
    assert_eq!(lagging.progress().durable, third.point);
    assert_eq!(lagging.progress().applied, second.point);
    let error = lagging
        .retarget(&ok_grant, 1, third.point.chain, &mut Fault::default())
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)), "{error:?}");
    assert!(
        error.to_string().contains("must stop exactly at the"),
        "{error}"
    );
    assert!(!behind.join("switch.v1").exists());
    drop(lagging);

    // Matching evidence commits the switch locally and is idempotent on reopen.
    let outcome = node
        .retarget(&ok_grant, local_rows, local_digest, &mut Fault::default())
        .unwrap();
    assert!(!outcome.resumed);
    assert_eq!(outcome.base, ok_grant.lineage().unwrap().base());
    assert_eq!(node.progress().base, outcome.base);
    assert_eq!(node.snapshot().rows[b"a".as_slice()], b"3");
    drop(node);

    let reopened = Standby::open(&replica).unwrap();
    let progress = reopened.progress();
    let base = ok_grant.lineage().unwrap().base();
    assert_eq!(progress.base, base);
    assert_eq!(progress.durable, base);
    assert_eq!(progress.applied, base);
    assert_eq!(
        reopened.switch_record().unwrap().phase,
        SwitchPhase::Committed
    );
    assert!(replica.join("follow/base/manifest.v1").exists());
    assert!(replica.join("follow/inbox").is_dir());
    assert!(replica.join("applied.v1").exists()); // legacy state preserved
    let mut again = reopened;
    let second = again
        .retarget(&ok_grant, local_rows, local_digest, &mut Fault::default())
        .unwrap();
    assert!(second.resumed);
}

#[test]
fn cli_retarget_reuses_anchor_data_and_first_sync_comes_from_child_line() {
    let fixture = Fixture::new();
    let topo = Topo::build(&fixture);
    let replica_b = topo.switcher(&fixture, "replica-b", "reader-b");
    let naddr = topo.new_main.address;

    // Offline switch command (the standby service is not running).
    let output = ok(&[
        "retarget",
        path(&replica_b),
        &topo.naddr,
        path(&topo.receipt),
    ]);
    assert!(output.contains("retargeted"), "{output}");
    assert!(output.contains("resumed=false"), "{output}");
    assert!(
        output.contains(&format!("base={}", topo.fork_base())),
        "{output}"
    );
    assert_eq!(ok(&["role", path(&replica_b)]), "role=standby\n");

    // Reopened directory presents the complete new child base.
    let node = Standby::open(&replica_b).unwrap();
    let progress = node.progress();
    let base = topo.fork_base();
    assert_eq!(progress.base, base);
    assert_eq!(progress.durable, base);
    assert_eq!(progress.applied, base);
    assert_eq!(node.snapshot().rows.get(b"a".as_slice()).unwrap(), b"v2");
    assert_eq!(node.snapshot().rows.get(b"b".as_slice()).unwrap(), b"base");
    assert_eq!(node.snapshot().rows.get(b"c".as_slice()).unwrap(), b"later");
    drop(node);
    // The parent-line evidence is left in place and the new generation exists.
    assert!(replica_b.join("base/manifest.v1").exists());
    assert!(
        replica_b
            .join("inbox")
            .join(format!("{:020}.batch", 3))
            .is_file()
    );
    assert!(replica_b.join("follow/base/manifest.v1").exists());
    assert!(replica_b.join("switch.v1").is_file());

    // Start the switched standby and sync against the new child primary.
    let standby = Service::start("standby", &replica_b, &[]);
    let client = standby.client();
    let report = client
        .sync_standby(naddr, WindowConfig::new(2).unwrap(), 2)
        .unwrap();
    assert_eq!(report.received, 1, "only the first child batch is due");
    assert_eq!(report.progress.durable, topo.child_point);
    assert_eq!(report.progress.applied, topo.child_point);
    assert_eq!(topo.child_point.timeline, topo.child);
    // The first batch after the switch is exactly the child-line LSN 4 whose
    // previous chain is the derived fork base chain.
    assert_eq!(topo.child_point.lsn, topo.anchor.lsn + 1);

    // Inherited anchor rows and the new child write are both visible.
    let a = client
        .read(&Query::exact(None, b"a".to_vec()).unwrap())
        .unwrap();
    assert_eq!(a.get(b"a"), Some(b"v2".as_slice()));
    let e = client
        .read(&Query::exact(None, b"e".to_vec()).unwrap())
        .unwrap();
    assert_eq!(e.get(b"e"), Some(b"child".as_slice()));

    let comparison = inspect::compare_live(topo.new_main.client(), client, 16).unwrap();
    assert!(
        matches!(
            comparison,
            Comparison::Compared {
                changed: 0,
                only_source: 0,
                only_replica: 0,
                ..
            }
        ),
        "{comparison}"
    );

    // Subsequent sync calls aimed at the old parent source are rejected.
    let old_error = client
        .sync_standby(topo.source.address, WindowConfig::new(2).unwrap(), 2)
        .unwrap_err();
    assert!(
        matches!(old_error, Error::Remote { ref code, .. } if code == "scope"),
        "{old_error:?}"
    );
    let cli_old = run(&[
        "sync",
        &standby.address.to_string(),
        &topo.saddr,
        path(&topo.cfg),
        "2",
    ]);
    assert!(!cli_old.status.success());
    assert!(String::from_utf8_lossy(&cli_old.stderr).contains("timeline"));

    // Repeating the offline switch recovers the committed state idempotently.
    drop(standby);
    let rerun = ok(&[
        "retarget",
        path(&replica_b),
        &topo.naddr,
        path(&topo.receipt),
    ]);
    assert!(rerun.contains("resumed=true"), "{rerun}");

    // An optional trailing old-source address makes the command verify the
    // grant against the durable fence at the parent source as well.
    let replica_old = topo.switcher(&fixture, "replica-b-old", "reader-b-old");
    let verified = ok(&[
        "retarget",
        path(&replica_old),
        &topo.naddr,
        path(&topo.receipt),
        &topo.saddr,
    ]);
    assert!(
        verified.contains("retargeted") && verified.contains("resumed=false"),
        "{verified}"
    );
    let old_node = Standby::open(&replica_old).unwrap();
    assert_eq!(old_node.progress().durable, topo.fork_base());
}

#[test]
fn cli_retarget_accepts_handoff_before_address_and_alias_name() {
    let fixture = Fixture::new();
    let topo = Topo::build(&fixture);
    let root = topo.switcher(&fixture, "replica-order", "reader-order");
    // Reversed positional order: root, handoff file, new primary address,
    // invoked through the `switch-follow` alias.
    let output = ok(&[
        "switch-follow",
        path(&root),
        path(&topo.receipt),
        &topo.naddr,
    ]);
    assert!(output.contains("retargeted"), "{output}");
    let node = Standby::open(&root).unwrap();
    assert_eq!(node.progress().durable, topo.fork_base());
}

#[test]
fn live_standby_rpc_retarget_then_syncs_only_child_line() {
    let fixture = Fixture::new();
    let topo = Topo::build(&fixture);
    let root = topo.switcher(&fixture, "replica-live", "reader-live");
    let standby = Service::start("standby", &root, &[]);
    let client = standby.client();

    let progress = client
        .retarget_standby(topo.new_main.address, &topo.grant())
        .unwrap();
    assert_eq!(progress.base, topo.fork_base());
    assert_eq!(progress.durable, topo.fork_base());
    assert_eq!(progress.applied, topo.fork_base());
    assert!(matches!(
        progress.role,
        replicaweir::timeline::Role::Standby
    ));

    let report = client
        .sync_standby(topo.new_main.address, WindowConfig::new(2).unwrap(), 2)
        .unwrap();
    assert_eq!(report.progress.applied, topo.child_point);

    let old_error = client
        .sync_standby(topo.source.address, WindowConfig::new(2).unwrap(), 2)
        .unwrap_err();
    assert!(matches!(old_error, Error::Remote { code, .. } if code == "scope"));
}

#[test]
fn retarget_fault_boundaries_reopen_as_old_state_or_new_base() {
    let fixture = Fixture::new();
    let topo = Topo::build(&fixture);
    // Each tuple is (CLI fault token, whether the commit marker is visible,
    // whether the staged generation directory exists). The promote-style
    // stage names are accepted as aliases for the same boundaries.
    let cases = [
        ("after-switch-intent", false, false),
        ("after-intent", false, false),
        ("after-switch-base", false, true),
        ("after-primary", false, true),
        ("after-switch-commit", true, true),
        ("after-role", true, true),
    ];
    for (stage, new_state, staged_generation) in cases {
        let name = format!("fault-{stage}");
        let root = topo.switcher(&fixture, &name, &format!("reader-{stage}"));

        let attempt = run(&[
            "retarget",
            path(&root),
            &topo.naddr,
            path(&topo.receipt),
            stage,
        ]);
        assert_eq!(
            attempt.status.code(),
            Some(75),
            "{stage}: {}",
            String::from_utf8_lossy(&attempt.stderr)
        );

        // Reopen in a fresh process context: the directory must present the
        // complete old follow state or the complete new child base.
        let node = Standby::open(&root).unwrap();
        let progress = node.progress();
        let record = node.switch_record().expect("switch record persists");
        let base = topo.fork_base();
        if new_state {
            assert_eq!(progress.durable, base, "{stage}");
            assert_eq!(progress.applied, base, "{stage}");
            assert_eq!(record.phase, SwitchPhase::Committed, "{stage}");
        } else {
            assert_eq!(progress.durable, topo.anchor, "{stage}");
            assert_eq!(progress.applied, topo.anchor, "{stage}");
            assert_eq!(record.phase, SwitchPhase::Intent, "{stage}");
        }
        assert_eq!(root.join("follow").exists(), staged_generation, "{stage}");
        drop(node);

        // Re-running the same invocation completes the transition.
        let recovery = ok(&["retarget", path(&root), &topo.naddr, path(&topo.receipt)]);
        assert!(recovery.contains("retargeted"), "{stage}: {recovery}");
        if new_state {
            assert!(recovery.contains("resumed=true"), "{stage}: {recovery}");
        } else {
            assert!(recovery.contains("resumed=false"), "{stage}: {recovery}");
        }

        // The recovered node follows the child line and receives its first
        // batch from the child timeline.
        let service = Service::start("standby", &root, &[]);
        let report = service
            .client()
            .sync_standby(topo.new_main.address, WindowConfig::new(2).unwrap(), 2)
            .unwrap();
        assert_eq!(report.progress.applied, topo.child_point, "{stage}");
        let old =
            service
                .client()
                .sync_standby(topo.source.address, WindowConfig::new(2).unwrap(), 2);
        assert!(matches!(old, Err(Error::Remote { code, .. }) if code == "scope"));
        drop(service);
    }
}
