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

Offline `audit-reads KIND ROOT HISTORY_QUERY_FILE` accepts a header of `RW-HISTORY-QUERIES-v1`, followed by tab-separated label, timeline, LSN, and hex key. It reports each requested value or an unavailable point and counts journal file reads made for the queries.

## Log reclamation

A source can drop old batches on behalf of its managed followers. The retention floor is the oldest point a follower may still use as an incremental cursor. `admit ADDRESS FOLLOWER` registers a managed follower. `retention ADDRESS` prints the durable floor and the managed set. `reclaim ADDRESS` advances and persists the floor, writes a checkpoint seed for the new floor, and deletes every batch at or below it.

The floor is the minimum durable receipt among the managed followers. A managed follower that has no receipt yet counts as the current floor, so admitting one holds reclamation at the current floor without ever moving it backwards. Because the managed set and the floor live in the checksummed `retention.v1` record, a source restarted after a follower disconnects still remembers that follower's receipt and will not reclaim past it.

A cursor exactly at the floor keeps following incrementally: the source serves a window starting there and accepts new commits. A cursor below the floor is answered with a `rebootstrap` error. The offline `rebootstrap-disk ROOT PRIMARY_ADDRESS [FAULT_STAGE]` command fetches a fresh seed at the floor, installs it over the standby's base and inbox, and resets its applied frontier; a subsequent `pull-disk` continues from the floor. `follow` does not recover automatically and returns the `rebootstrap` error to the operator.

`reclaim` writes the checkpoint first, then the floor record, then deletes the batches, so a crash leaves either the old floor or the new one, never a partial mix. Leftover files from an interrupted deletion are ignored on open and cleared by the next reclaim.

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

The listener is loopback-only and assumes trusted processes on an isolated host. Timeline and follower IDs are operator assigned and must be unique in the deployment. Integrity hashes detect record and chain mismatches. User authentication, consensus election, forced failover, and automatic source discovery are outside the service boundary. `reclaim` bounds how much v1 history a source keeps.
