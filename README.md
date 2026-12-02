# ReplicaWeir

ReplicaWeir is a local database replication service with a durable primary, a read-only standby, and explicit planned handoff. A primary assigns each atomic batch a consecutive log sequence number (LSN), publishes it durably, and ships bounded windows over loopback TCP. A standby persists received batches before applying them and serves reads at its last durable apply point.

## Build and run

Use Rust 1.90 or later on Linux. The crate uses the standard library and builds offline.

```sh
cargo build --offline --locked --release
cargo test --offline --locked --all-targets
target/release/replicaweir help
python3 scripts/demo.py target/release/replicaweir /tmp/replicaweir-demo
mkdir /tmp/replicaweir-bench
cargo run --offline --locked --release --example bench -- /tmp/replicaweir-bench 128
```

The demo and benchmark require new fixture directories. The demo creates its directory, and the benchmark creates new children under its supplied directory. On the isolated validation image, the command environment sets `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=/usr/bin/cc` to select the image's system compiler. A standard Linux Rust installation can use its default linker.

## Operate the two nodes

Create distinct directories and choose a unique timeline for each new root or fork. A node has one writer owner at a time. Offline commands that open a data directory require the corresponding service to be stopped. Services can bind to port 0 and print an assigned address after opening storage.

```sh
RW=target/release/replicaweir
mkdir -p var
$RW init-primary var/source main
$RW serve-primary var/source 127.0.0.1:8200
```

From another terminal, send a batch and export its current point. Values and keys use lowercase hexadecimal, including an empty argument for an empty value. Each `commit` groups all listed operations into one visible batch.

```sh
$RW commit 127.0.0.1:8200 put 61 31 put 62 32
$RW export-seed 127.0.0.1:8200 var/seed 1
$RW seed-check var/seed
$RW init-standby var/replica replica-a var/seed
$RW serve-standby var/replica 127.0.0.1:8201
```

From a third terminal, advance and inspect both frontiers. The initial zero apply limit receives durable batches while the read point stays fixed. `sync` transfers one window and publishes a cumulative receipt. `apply` is local only. A later `sync` sends the updated receipt, and `follow` drives repeated windows toward its initial source head.

```sh
$RW commit 127.0.0.1:8200 put 61 33 delete 62
$RW window-write var/entries.v1 2
$RW sync 127.0.0.1:8201 127.0.0.1:8200 var/entries.v1 0
$RW lag 127.0.0.1:8200 127.0.0.1:8201
$RW read 127.0.0.1:8201 latest key 61
$RW compare-live 127.0.0.1:8200 127.0.0.1:8201 16
$RW follow 127.0.0.1:8201 127.0.0.1:8200 var/entries.v1 2 10 25
```

`read ADDRESS at TIMELINE LSN` reads a retained point on the current timeline. The point must be applied. Read ranges use inclusive lower and upper keys and return up to 64 rows. `compare-live` uses internal exclusive-cursor pages fixed to the exact shared point and returns row differences or an incomparable reason. Offline `compare`, `verify-archive` and `audit-samples` inspect persisted state. The optional archive window excludes its lower LSN and includes its upper LSN. A latency input starts with `RW-LATENCY-SAMPLES-v1`, followed by tab-separated timeline, LSN, chain and apply time in epoch milliseconds.

## Durable quorum commits

The ordinary `commit` command remains fully asynchronous: the batch is durable in the primary WAL and the call returns its point immediately. For commits that must wait for managed replicas, `durable-commit` (aliases `commit-durable`, `quorum-commit`, `commit-quorum`, `durable-write`, `reliable-commit`) takes a client-chosen request id, the number of distinct followers that must confirm, and a mode:

```sh
$RW durable-commit 127.0.0.1:8200 order-42 2 durable put 61 31
request=order-42 point=main:4:<chain> required=2 mode=durable confirmed=0 state=pending satisfied=0 replayed=0 followers=-
point=main:4:<chain> previous=<prev> committed_ms=... operations=1
```

The batch is already committed in the local WAL when the ticket is returned. If fewer than `required` distinct followers have qualifying receipts, the command reports `state=pending` (exit 0) — the transaction is not rolled back and the request stays queryable with `commit-status` (aliases `commit-query`, `commit-result`, `durable-status`, `quorum-status`, `commit-state`). Poll with `commit-wait ADDRESS REQUEST_ID [TIMEOUT_MS] [POLL_MS]`, list every request with `commit-list`, or pass `--wait [--timeout-ms MS] [--poll-ms MS]` to `durable-commit`/`commit`. The same options are available as flags on plain `commit` (`--request-id ID --require N --mode durable|applied`).

Confirmation counting is by follower identity from the cumulative ACK book: one replica with several connections or repeated ACKs is one confirmation. ACKs on another timeline, with a mismatched chain, or beyond the primary's real head are rejected. In `durable` mode a follower counts once its durable inbox reaches the commit point — receiving without applying is sufficient. In `applied` mode (`--mode applied`) the follower's applied frontier must reach the real readable point, so an unapplied inbox does not satisfy it; advance the standby with `sync ... APPLY_LIMIT`/`apply` and its next cumulative receipt counts.

The requirement is persisted as `commits/<request-id>.commit` next to the ACK book. Resending the identical request id with the identical write set returns the original batch with `replayed=1` and never appends a second batch; reusing the id with a different write set fails with `conflict`. After a primary restart the requirements and receipts are reloaded and the original commit points are rechecked, so a pending ticket can still become `satisfied` when replicas acknowledge the restarted primary. The CLI `record-ack ADDRESS FOLLOWER DUR_TL DUR_LSN DUR_CHAIN APP_TL APP_LSN APP_CHAIN` injects a cumulative receipt for diagnostics and tests.

Offline `audit-reads KIND ROOT HISTORY_QUERY_FILE` accepts a header of `RW-HISTORY-QUERIES-v1`, followed by tab-separated label, timeline, LSN, and hex key. It reports each requested value or an unavailable point and counts journal file reads made for the queries.

## Planned handoff

Read the current source point from `primary-status`. Sync and apply the standby until its cumulative durable and applied ACKs equal that exact point. Stop the standby service. Keep the source available to answer the fence and its verification.

```sh
$RW fence 127.0.0.1:8200 replica-a next-main main LSN CHAIN var/handoff.v1
$RW promote var/replica 127.0.0.1:8200 var/handoff.v1
$RW serve-primary var/replica 127.0.0.1:8202
```

`fence` permanently disables writes to the old source before issuing a receipt. `promote` checks the live source holds that durable receipt and checks the local applied point. The new root inherits the rows and starts a child timeline at the fork LSN. New batches start at its next LSN. Repeating the same promote invocation recovers an interrupted role transition. The source remains readable and can be restarted at its previous address for proof verification.

## v1 persistence and fault controls

The v1 formats are written and read during normal operation. Primary and standby journal segments are immutable per-batch files. The applied frontier, role, lineages, handoff and per-follower cumulative receipts are separately checksummed records. A seed directory contains an ordered manifest and a complete set of checksummed row chunks. The standby accepts a seed at a retained historical point and follows subsequent batches. The v1 window configuration stores entry count. See [v1 formats](docs/v1.md).

The offline `pull-disk` command supports `before-send`, `after-receive`, `after-apply`, `before-ack` and `after-ack`. `apply-disk` supports `after-apply`. `promote` supports `after-intent`, `after-primary` and `after-role`. Each enabled fault terminates that invocation with 75 at the named boundary. These commands require an idle standby directory. A source started with `drop-ack-reply-once` records its first successful ACK and closes that connection before returning the reply.

The listener is loopback-only and assumes trusted processes on an isolated host. Timeline and follower IDs are operator assigned and must be unique in the deployment. Integrity hashes detect record and chain mismatches. User authentication, consensus election, forced failover, and automatic source discovery are outside the service boundary. A source keeps its full v1 history.
