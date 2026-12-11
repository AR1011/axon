# axon-repl

Optional lease-fenced, pipelined quorum replication built on top of `axon::files::Log` and `axon-cluster`.

## Highlights

- **I/O-free pure state machine** (`src/core.rs`) for quorum commit tracking, `EpochStart` commit barriers, prefix matching, rollback, sliding-window pipelining, and membership updates.
- **Lease-fenced leadership** using `LeaseClient::acquire_with` with a liveness gate, `LeaseGuard::lost()` async loss notification, and `Cluster::publish_epoch` primary routing.
- **Pipelined follower replication** (`max_in_flight` concurrent batches per follower) directly from `LogReader` and `DurableWatch` with zero blocking thread pools.
- **Safe failover and planned switchover** combining push `LeaseWatch`, pre-vote and durable fenced votes over `(last_epoch, last_seq)`, and 1-RTT `LeaseGuard::transfer_to`.
- **Single-member learner catch-up and atomic voter swap** via `PaxosLeases` compare-and-set (`replace_voter`) and clean `leave`.
- **Single-WAL persistence** storing both log entries and local replication metadata (`put_meta` / `meta`) inside one `axon::files::Log`.

## Log compaction

The WAL holds the entries above a log floor. Past `ReplConfig::wal_max_bytes` a proposal is refused with
`ReplError::Storage`, and a follower takes no entries and stays behind. Once the application has durably persisted its
state through a sequence number, `group.compact_log(seq)` makes it the floor: the entries up to it leave the WAL, whose
dead segments are then removed, and a restart applies only the entries above it. Each replica compacts its own log;
`current_log_floor()` and `log_floor()` report the durable floor.

A follower that needs entries below the primary's floor is sent an `InstallSnapshot`. Its
`ReplicatedApp::bootstrap_snapshot` fetches the state from the primary and returns the sequence number it covers; the
follower takes the primary's floor and gets the entries after it as usual. Without a snapshot (the default returns
`Ok(0)`) the follower stays behind, asked again at most once a heartbeat, and the other voters go on.

See [the TLA+ model](../../spec/tla/ReplGroup.tla) for the formally checked safety invariants.
