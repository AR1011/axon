# Changelog

Every axon crate has the same version. Before 0.3, a minor version may break the API.

## 0.2.0

### Breaking changes

- `Cluster::start_request_to` takes one more argument, `due: Option<Duration>`: when the answer is due after the
  session admits the request. `None` means no deadline: the call ends with its answer, the loss of its session, or a
  drop of the `PendingReply`. To keep the old behaviour, pass `Some(cluster.request_timeout())`. `request_to` is
  unchanged.
- `RelayCore::push_failed` no longer takes `now`.
- `RelayStats` gains `push_unsent` and `DownstreamStats` gains `unsent` (exposed as counter `stream.push_unsent`).

### Behaviour changes

- A stream push's call has no deadline. On a session that is up, a push arrives in order however slow the session is,
  so it is never sent again there. A child that applies no push for `downstream_expiry` while one waits is dropped, as
  before, and asks again.
- A push that no session admitted (`Busy`, or an outbox still full after `request_timeout`) goes again alone, counts in
  `push_unsent` (`stream.push_unsent`), and does not count in `push_resent`. A driver of `RelayCore` tells it so with the
  new `RelayCore::push_unsent`, and keeps `push_failed` for a call that failed with its session.
- A node's first lease is renewed on the renew loop's next tick. A grant that answers late is renewed early: at its
  deadline less one renew interval, when the next tick would come later, and at least a quarter interval after the
  last renewal sent: late grants that keep coming share one early renewal each quarter interval.
- A node that stays a member keeps a handed-off key of an eager kind due until it finds the key running, held by a
  node it reaches, or its patience ends. Before, it forgot the key once the new owner answered.
- A leaving node hands each eager key on a second time after its release, so a leave waits one more round trip per
  eager key. When the owner's start stopped waiting before the release landed, that second hand-off starts the key.
- The WAN recipe in the cluster guide ([spec/wan.md](spec/wan.md) section 9) now holds up to a 250 ms worst link:
  `PaxosConfig::lease` is 11 s (was 10 s) and `operation_timeout` 8 s (was 7 s).

### Bug fixes

- A Bulk push on a slow session that stayed up timed out after `request_timeout`, and the parent sent its whole
  window again behind the copies still queued. The child then read under half the link's rate.
- A push that waited past `request_timeout` for room in a full outbox did the same: the parent sent again every push
  still queued on a session that stayed up.
- A node that held no lease and then took one renewed it one tick late. A grant that took more than half a renew
  interval could then lose every key the node held, with no fault.
- A grant that answered later than the grace less an interval and a renewal's answer lost its key, with no fault.
- When the early renewal of a grant that answered late failed with an error other than `Lost`, for the whole call or
  for some keys, it was not tried again before the next tick, and the key could be lost at its deadline with no fault
  that lasted. It is now tried again a quarter interval later, until that grant's deadline.
- A grant at the same instant as a renewal made the renew loop renew again at once, without end, on a paused clock.
- An eager key that a node staying a member handed to an owner that crashed before its start, or that gave up before
  the old node's release landed, was lost. A leaving node's hand-off still loses the key if the owner crashes before
  its start.
- When a child was dropped and asked again before its push task saw the drop, the calls of its old channel held
  their call slots until the new channel sent its first push.
- A relay refused no unknown stream in a namespace with no configured upstream tiers; it now answers `UnknownStream`.
- A Paxos lease acceptor now refuses epochs more than a day ahead of its clock.
- A stream advert now advances a key's epoch fence only when it comes from the origin that serves the key.
- Replicated-log peer messages are now accepted only from the session's own voter and at epochs the lease service has shown.
