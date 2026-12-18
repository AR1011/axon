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

## Who is trusted for what

A replica judges every peer message by the node its session authenticated, never by the ids in the body, and checks
it against the group's voters and its lease. It does this whatever `ClusterConfig::authorizer` allows, so a member
outside the group, or one that only has the cluster's credential, cannot lead it.

| Message | Taken only from |
|---|---|
| `Append`, heartbeat, `InstallSnapshot` | a voter, under its own id, at an epoch the lease service has shown this replica, and not at the newest one while the lease shows another member holding it; or the lease's holder under no voter's id (a primary that replaced itself). A snapshot is fetched from that member, not from a name in the body |
| `Vote` | a voter, about itself, on the same terms for the epoch it asks for |
| `PreVote` | a voter, about itself |
| `Switchover` | the member `Append` is taken from, at the same epoch |
| answers | the voter the request went to, over its session |

A primary writes the voters into the lease again under its epoch before it asks for votes, so a quorum read of the
lease shows that epoch even when it names no holder. A claim the replica cannot back yet, as when its lease watch
lags a new primary, waits for one quorum read of the lease (16 requests at most); refused after it, the request goes
unanswered and changes nothing.

Epochs come from the lease service only: a lease's fencing epoch, or a later ballot of the same lease. A replica
takes an epoch from a peer, in a request or an answer, only when the lease service has shown it that epoch, so no
member can make the group remember a far-future or largest epoch that no lease would reach; a higher epoch in an
answer that no lease showed is treated as a failed call. A pre-vote compares logs, not epochs. An epoch stored before
this rule gives way when the replica learns the lease's newest epoch: a grant to itself, or a quorum read that shows
the lease held, at start or before judging a request below its epoch. Lease epochs only grow, so nothing above that
one was granted; the replica then takes it, or its log's last epoch if that is higher, and forgets the vote it cast
above it. Entries a forged primary wrote into a log before the upgrade stay there: rebuild that replica.

Still trusted: a voter, not to claim an epoch the lease shows but another voter holds; the primary, for the entries
and commit index it sends, as in any crash-tolerant protocol; the lease service, for the epochs it grants and who
holds them. Node ids are only as strong as the transport's
credential: under `SharedSecret` any holder of the secret can claim any node id, so use `CertificateIdentity` when the
group's members must be told apart ([cluster § Security](../axon/guide/cluster.md#security)).

See [the TLA+ model](../../spec/tla/ReplGroup.tla) for the formally checked safety invariants.
