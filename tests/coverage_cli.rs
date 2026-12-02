mod common;

use common::{Fixture, Service, ok, path, run};

// End-to-end coverage behavior driven through the CLI, including a restart so
// the persisted RW-COVERAGE-v1 record is proven to survive reopen.
#[test]
fn cli_scoped_standby_filters_seed_batches_and_keeps_frontiers_across_restart() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let standby_path = fixture.path("standby");
    let package = fixture.path("package");
    let config = fixture.path("window.v1");

    ok(&["init-primary", path(&primary_path), "rng"]);
    let main = Service::start("primary", &primary_path, &[]);
    let source = main.address.to_string();
    // Seed keys on both sides and inside coverage [62..=64] (b..=d).
    ok(&[
        "commit",
        &source,
        "put", "61", "6c6f77", // a=low, outside
        "put", "62", "6231",   // b=1, inside
        "put", "63", "6331",   // c=1, inside
        "put", "65", "68696768", // e=high, outside
    ]);
    ok(&["export-seed", &source, path(&package), "1"]);
    ok(&["window-write", path(&config), "4"]);
    // Coverage b..=d via optional lower/upper hex bounds.
    ok(&[
        "init-standby",
        path(&standby_path),
        "rng-reader",
        path(&package),
        "62",
        "64",
    ]);
    let read = Service::start("standby", &standby_path, &[]);
    let replica = read.address.to_string();

    // Batch fully outside coverage: must still advance durable/applied watermarks.
    let missed = ok(&["commit", &source, "put", "61", "78", "put", "65", "79"]);
    let missed_lsn = missed
        .split_whitespace()
        .find(|token| token.starts_with("point=rng:"))
        .and_then(|token| token.split(':').nth(1))
        .unwrap()
        .to_string();
    // Mixed batch touching covered key b and outside key a.
    ok(&["commit", &source, "put", "62", "6232", "put", "61", "79"]);

    let sync_report = ok(&["sync", &replica, &source, path(&config), "4"]);
    // Both batches applied even though one never materialized a row.
    assert!(sync_report.contains(&format!("applied=rng:{}:", missed_lsn.parse::<u64>().unwrap() + 1)));
    assert!(sync_report.contains("pending=0"));

    // Covered point read works; uncovered point read is an explicit scope error.
    let covered = ok(&["read", &replica, "latest", "key", "62"]);
    assert!(covered.contains("62\t6232"));
    let outside = run(&["read", &replica, "latest", "key", "61"]);
    assert!(!outside.status.success());
    let stderr = String::from_utf8_lossy(&outside.stderr);
    assert!(stderr.contains("scope"), "{stderr}");
    assert!(stderr.contains("outside standby coverage"), "{stderr}");

    // Full read only returns materialized interval rows b..=d.
    let all = ok(&["read", &replica, "latest", "all"]);
    assert!(all.contains("62\t6232"));
    assert!(all.contains("63\t6331"));
    assert!(!all.contains("61\t"));
    assert!(!all.contains("65\t"));

    // Reconciliation reports no differences despite un-replicated outside rows.
    let compare = ok(&["compare-live", &source, &replica, "1"]);
    assert!(compare.contains("changed=0 only_source=0 only_replica=0"), "{compare}");

    // Stop both services before running offline inspection commands.
    drop(read);
    drop(main);

    // Restart persistence: the RW-COVERAGE-v1 record and filtered rows survive.
    let disk_read = ok(&["read-disk", "standby", path(&standby_path), "latest", "all"]);
    assert!(disk_read.contains("62\t6232"));
    assert!(!disk_read.contains("61\t"));
    let disk_outside = run(&[
        "read-disk",
        "standby",
        path(&standby_path),
        "latest",
        "key",
        "65",
    ]);
    assert!(!disk_outside.status.success());
    assert!(
        String::from_utf8_lossy(&disk_outside.stderr).contains("outside standby coverage")
    );
    // Offline compare stays clean against the full primary root.
    let offline = ok(&["compare", path(&primary_path), path(&standby_path)]);
    assert!(offline.contains("changed=0 only_source=0 only_replica=0"), "{offline}");

    // Reopen the standby and confirm coverage enforcement still applies live.
    let reopened = Service::start("standby", &standby_path, &[]);
    let replica2 = reopened.address.to_string();
    let live_outside = run(&["read", &replica2, "latest", "key", "61"]);
    assert!(!live_outside.status.success());
    assert!(
        String::from_utf8_lossy(&live_outside.stderr).contains("outside standby coverage")
    );
}

#[test]
fn cli_open_ended_and_dash_bounds_initialize_valid_coverage() {
    let fixture = Fixture::new();
    let primary_path = fixture.path("primary");
    let package = fixture.path("package");
    ok(&["init-primary", path(&primary_path), "openb"]);
    let main = Service::start("primary", &primary_path, &[]);
    let source = main.address.to_string();
    ok(&["commit", &source, "put", "61", "31", "put", "7a", "32"]);
    ok(&["export-seed", &source, path(&package), "1"]);

    // Lower bound only: everything at or above b is materialized.
    let lower_only = fixture.path("lower-only");
    ok(&[
        "init-standby",
        path(&lower_only),
        "lo-reader",
        path(&package),
        "62",
        "-",
    ]);
    let lower_node = Service::start("standby", &lower_only, &[]);
    drop(lower_node);
    let lower_read = ok(&["read-disk", "standby", path(&lower_only), "latest", "all"]);
    assert!(!lower_read.contains("61\t"));
    assert!(lower_read.contains("7a\t32"));

    // Upper bound only: everything at or below z is materialized.
    let upper_only = fixture.path("upper-only");
    ok(&[
        "init-standby",
        path(&upper_only),
        "up-reader",
        path(&package),
        "-",
        "7a",
    ]);
    let upper_read = ok(&["read-disk", "standby", path(&upper_only), "latest", "all"]);
    assert!(upper_read.contains("61\t31"));
    assert!(upper_read.contains("7a\t32"));

    // Reversed bounds are rejected.
    let bad = fixture.path("bad");
    let reversed = run(&[
        "init-standby",
        path(&bad),
        "bad-reader",
        path(&package),
        "7a",
        "61",
    ]);
    assert!(!reversed.status.success());
    assert!(!bad.exists());
}
