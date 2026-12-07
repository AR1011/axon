# axon-repl

Optional lease-fenced, pipelined quorum replication built on top of `axon::files::Log` and `axon-cluster`.

## Highlights

- **I/O-free pure state machine** (`src/core.rs`) for quorum commit tracking, `EpochStart` commit barriers, prefix matching, rollback, sliding-window pipelining, and membership updates.
- **Lease-fenced leadership** using `LeaseClient::acquire_with` with a liveness gate, `LeaseGuard::lost()` async loss notification, and `Cluster::publish_epoch` primary routing.
- **Pipelined follower replication** (`max_in_flight` concurrent batches per follower) directly from `LogReader` and `DurableWatch` with zero blocking thread pools.
- **Safe failover and planned switchover** combining push `LeaseWatch`, pre-vote and durable fenced votes over `(last_epoch, last_seq)`, and 1-RTT `LeaseGuard::transfer_to`.
- **Single-member learner catch-up and atomic voter swap** via `PaxosLeases` compare-and-set (`replace_voter`) and clean `leave`.
- **Single-WAL persistence** storing both log entries and local replication metadata (`put_meta` / `meta`) inside one `axon::files::Log`.

See [the TLA+ model](../../spec/tla/ReplGroup.tla) for the formally checked safety invariants.
