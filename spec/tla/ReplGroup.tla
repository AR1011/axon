----------------------------- MODULE ReplGroup -----------------------------
(*
 * Formal safety model of axon-repl: lease-fenced quorum replication with
 * EpochStart commit barriers, durable fenced voting with log-completeness
 * checks, prefix-matched log replication and rollback, and 1-RTT planned
 * lease switchover.
 *
 * Checked invariants:
 *   - ElectionSafety: at most one primary per epoch (ever, and simultaneously).
 *   - LogMatching: equal (seq, epoch) implies identical prefixes 1..seq.
 *   - CommittedPrefixDurability: every committed entry is durable on every
 *     future primary and is never overwritten on any node.
 *   - SwitchoverSafety: planned transfer releases the old primary before the
 *     target becomes primary, target holds the committed prefix, and old/new
 *     primaries never overlap.
 *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Nodes,              \* Voter set, e.g. {n1, n2, n3}
    MaxEpoch,           \* Bound on monotonic lease epochs, e.g. 3
    MaxLogLen,          \* Bound on log length per node, e.g. 3
    Values,             \* Client payload domain, e.g. {"v1", "v2"}
    CheckLogOnVote,     \* TRUE in protocol; FALSE in mutation to test safety catch
    EnforceEpochBarrier \* TRUE in protocol; FALSE in mutation to test Figure 8 catch

VARIABLES
    leaseHolder,        \* Current lease holder (0 if free)
    leaseEpoch,         \* Monotonic epoch counter of the lease authority
    preferredNext,      \* Target node for planned 1-RTT switchover (0 if none)
    role,               \* [Nodes -> {"follower", "candidate", "primary"}]
    epoch,              \* [Nodes -> 0..MaxEpoch] durable current_epoch
    votedFor,           \* [Nodes -> Nodes \cup {0}] durable voted_for
    log,                \* [Nodes -> Seq([e: 1..MaxEpoch, k: {"barrier", "data"}, v: Values \cup {""}])]
    commitIdx,          \* [Nodes -> 0..MaxLogLen]
    votes,              \* [Nodes -> SUBSET Nodes] votes collected as candidate
    primariesEver,      \* History: [1..MaxEpoch -> SUBSET Nodes]
    committedLog,       \* History: [1..MaxLogLen -> [e: 0..MaxEpoch, k: STRING, v: STRING]]
    switchoverTarget,   \* History: current active switchover target (0 if none)
    switchoverFrom,     \* History: old primary that initiated switchover (0 if none)
    switchoverEpoch     \* History: epoch of the old primary during switchover

vars == <<leaseHolder, leaseEpoch, preferredNext, role, epoch, votedFor, log, commitIdx,
          votes, primariesEver, committedLog, switchoverTarget, switchoverFrom, switchoverEpoch>>

NoNode == 0
EmptyEntry == [e |-> 0, k |-> "", v |-> ""]

Majorities == {Q \in SUBSET Nodes : 2 * Cardinality(Q) > Cardinality(Nodes)}

LastSeq(n) == Len(log[n])
LastEpoch(n) == IF Len(log[n]) = 0 THEN 0 ELSE log[n][Len(log[n])].e
EntryEpoch(n, s) == IF s = 0 THEN 0 ELSE log[n][s].e

LogUpToDate(candE, candS, n) ==
    \/ candE > LastEpoch(n)
    \/ (candE = LastEpoch(n) /\ candS >= LastSeq(n))

Min(a, b) == IF a <= b THEN a ELSE b

Init ==
    /\ leaseHolder = NoNode
    /\ leaseEpoch = 0
    /\ preferredNext = NoNode
    /\ role = [n \in Nodes |-> "follower"]
    /\ epoch = [n \in Nodes |-> 0]
    /\ votedFor = [n \in Nodes |-> NoNode]
    /\ log = [n \in Nodes |-> <<>>]
    /\ commitIdx = [n \in Nodes |-> 0]
    /\ votes = [n \in Nodes |-> {}]
    /\ primariesEver = [e \in 1..MaxEpoch |-> {}]
    /\ committedLog = [s \in 1..MaxLogLen |-> EmptyEntry]
    /\ switchoverTarget = NoNode
    /\ switchoverFrom = NoNode
    /\ switchoverEpoch = 0

\* Lease expires or holder crashes/loses lease; primary steps down immediately via LeaseGuard::lost().
LeaseLose(n) ==
    /\ leaseHolder = n
    /\ leaseHolder' = NoNode
    /\ preferredNext' = NoNode
    /\ role' = [role EXCEPT ![n] = "follower"]
    /\ votes' = [votes EXCEPT ![n] = {}]
    /\ IF switchoverTarget = n
       THEN /\ switchoverTarget' = NoNode
            /\ switchoverFrom' = NoNode
            /\ switchoverEpoch' = 0
       ELSE UNCHANGED <<switchoverTarget, switchoverFrom, switchoverEpoch>>
    /\ UNCHANGED <<leaseEpoch, epoch, votedFor, log, commitIdx, primariesEver, committedLog>>

\* A voter acquires a free lease (respecting preferredNext during planned switchover)
\* and transitions into Candidate at the new monotonic epoch.
AcquireLeaseAndCandidate(n) ==
    /\ leaseHolder = NoNode
    /\ (preferredNext = NoNode \/ preferredNext = n)
    /\ leaseEpoch < MaxEpoch
    /\ LET e == leaseEpoch + 1 IN
       /\ e > epoch[n]
       /\ leaseHolder' = n
       /\ leaseEpoch' = e
       /\ preferredNext' = NoNode
       /\ role' = [role EXCEPT ![n] = "candidate"]
       /\ epoch' = [epoch EXCEPT ![n] = e]
       /\ votedFor' = [votedFor EXCEPT ![n] = n]
       /\ votes' = [votes EXCEPT ![n] = {n}]
       /\ UNCHANGED <<log, commitIdx, primariesEver, committedLog,
                      switchoverTarget, switchoverFrom, switchoverEpoch>>

\* Voter v grants a durable fenced vote to candidate c at c's epoch.
GrantVote(c, v) ==
    /\ role[c] = "candidate"
    /\ v # c
    /\ v \notin votes[c]
    /\ LET e == epoch[c] IN
       /\ e >= epoch[v]
       /\ (e > epoch[v] \/ votedFor[v] \in {NoNode, c})
       /\ (CheckLogOnVote => LogUpToDate(LastEpoch(c), LastSeq(c), v))
       /\ epoch' = [epoch EXCEPT ![v] = e]
       /\ votedFor' = [votedFor EXCEPT ![v] = c]
       /\ role' = IF e > epoch[v] THEN [role EXCEPT ![v] = "follower"] ELSE role
       /\ votes' = [votes EXCEPT ![c] = @ \cup {v}]
       /\ UNCHANGED <<leaseHolder, leaseEpoch, preferredNext, log, commitIdx,
                      primariesEver, committedLog, switchoverTarget, switchoverFrom, switchoverEpoch>>

\* Candidate with valid lease and majority of durable votes becomes Primary and appends EpochStart barrier.
BecomePrimary(c) ==
    /\ role[c] = "candidate"
    /\ leaseHolder = c
    /\ epoch[c] = leaseEpoch
    /\ votes[c] \in Majorities
    /\ Len(log[c]) < MaxLogLen
    /\ LET e == epoch[c]
           barrier == [e |-> e, k |-> "barrier", v |-> ""]
       IN
       /\ role' = [role EXCEPT ![c] = "primary"]
       /\ log' = [log EXCEPT ![c] = Append(@, barrier)]
       /\ primariesEver' = [primariesEver EXCEPT ![e] = @ \cup {c}]
       /\ IF switchoverTarget = c /\ e > switchoverEpoch
          THEN /\ switchoverTarget' = NoNode
               /\ switchoverFrom' = NoNode
               /\ switchoverEpoch' = 0
          ELSE UNCHANGED <<switchoverTarget, switchoverFrom, switchoverEpoch>>
       /\ UNCHANGED <<leaseHolder, leaseEpoch, preferredNext, epoch, votedFor, commitIdx, votes, committedLog>>

\* Active primary appends a client proposal.
Propose(p, val) ==
    /\ role[p] = "primary"
    /\ leaseHolder = p
    /\ epoch[p] = leaseEpoch
    /\ Len(log[p]) < MaxLogLen
    /\ LET entry == [e |-> epoch[p], k |-> "data", v |-> val] IN
       /\ log' = [log EXCEPT ![p] = Append(@, entry)]
       /\ UNCHANGED <<leaseHolder, leaseEpoch, preferredNext, role, epoch, votedFor,
                      commitIdx, votes, primariesEver, committedLog,
                      switchoverTarget, switchoverFrom, switchoverEpoch>>

\* Primary replicates one next entry (with prefix check + conflict rollback) to follower f.
ReplicateEntry(p, f) ==
    /\ role[p] = "primary"
    /\ f # p
    /\ epoch[p] >= epoch[f]
    /\ \E s \in 1..Len(log[p]) :
       LET prev == s - 1 IN
       /\ prev <= Len(log[f])
       /\ (IF prev = 0 THEN TRUE ELSE log[f][prev].e = log[p][prev].e)
       /\ (IF s > Len(log[f]) THEN TRUE ELSE log[f][s].e # log[p][s].e)
       /\ LET prefix == IF prev = 0 THEN <<>> ELSE SubSeq(log[f], 1, prev)
              newLog == Append(prefix, log[p][s])
              newCommit == Min(commitIdx[p], Len(newLog))
          IN
          /\ log' = [log EXCEPT ![f] = newLog]
          /\ epoch' = [epoch EXCEPT ![f] = epoch[p]]
          /\ votedFor' = IF epoch[p] > epoch[f] THEN [votedFor EXCEPT ![f] = NoNode] ELSE votedFor
          /\ role' = [role EXCEPT ![f] = "follower"]
          /\ commitIdx' = [commitIdx EXCEPT ![f] = IF newCommit > @ THEN newCommit ELSE @]
          /\ UNCHANGED <<leaseHolder, leaseEpoch, preferredNext, votes, primariesEver,
                         committedLog, switchoverTarget, switchoverFrom, switchoverEpoch>>

\* Primary advances commitIdx when a majority matches through s (enforcing EpochStart barrier rule).
AdvanceCommit(p) ==
    /\ role[p] = "primary"
    /\ leaseHolder = p
    /\ epoch[p] = leaseEpoch
    /\ \E s \in (commitIdx[p] + 1)..Len(log[p]) :
       /\ (EnforceEpochBarrier => log[p][s].e = epoch[p])
       /\ LET acked == {n \in Nodes : IF Len(log[n]) >= s THEN log[n][s].e = log[p][s].e ELSE FALSE} IN
          /\ acked \in Majorities
          /\ commitIdx' = [commitIdx EXCEPT ![p] = s]
          /\ committedLog' = [i \in 1..MaxLogLen |->
                                IF i <= s /\ committedLog[i] = EmptyEntry
                                THEN log[p][i]
                                ELSE committedLog[i]]
          /\ UNCHANGED <<leaseHolder, leaseEpoch, preferredNext, role, epoch, votedFor, log,
                         votes, primariesEver, switchoverTarget, switchoverFrom, switchoverEpoch>>

\* Planned 1-RTT switchover: primary verifies target t has caught up to primary's log,
\* steps down, sets preferredNext = t, and releases lease atomically.
PlannedSwitchover(p, t) ==
    /\ role[p] = "primary"
    /\ leaseHolder = p
    /\ epoch[p] = leaseEpoch
    /\ t # p
    /\ Len(log[t]) >= Len(log[p])
    /\ \A i \in 1..Len(log[p]) : log[t][i] = log[p][i]
    /\ leaseHolder' = NoNode
    /\ preferredNext' = t
    /\ role' = [role EXCEPT ![p] = "follower"]
    /\ votes' = [votes EXCEPT ![p] = {}]
    /\ switchoverTarget' = t
    /\ switchoverFrom' = p
    /\ switchoverEpoch' = epoch[p]
    /\ UNCHANGED <<leaseEpoch, epoch, votedFor, log, commitIdx, primariesEver, committedLog>>

Next ==
    \/ \E n \in Nodes : LeaseLose(n)
    \/ \E n \in Nodes : AcquireLeaseAndCandidate(n)
    \/ \E c, v \in Nodes : GrantVote(c, v)
    \/ \E c \in Nodes : BecomePrimary(c)
    \/ \E p \in Nodes, val \in Values : Propose(p, val)
    \/ \E p, f \in Nodes : ReplicateEntry(p, f)
    \/ \E p \in Nodes : AdvanceCommit(p)
    \/ \E p, t \in Nodes : PlannedSwitchover(p, t)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety Invariants *)

ElectionSafety ==
    /\ \A e \in 1..MaxEpoch : Cardinality(primariesEver[e]) <= 1
    /\ \A a, b \in Nodes : (role[a] = "primary" /\ role[b] = "primary") => a = b

LogMatching ==
    \A a, b \in Nodes :
        \A s \in 1..Min(Len(log[a]), Len(log[b])) :
            (log[a][s].e = log[b][s].e) =>
                (\A i \in 1..s : log[a][i] = log[b][i])

CommittedPrefixDurability ==
    /\ \A s \in 1..MaxLogLen :
        committedLog[s] # EmptyEntry =>
            /\ \A p \in Nodes : role[p] = "primary" =>
                (Len(log[p]) >= s /\ log[p][s] = committedLog[s])
            /\ \A n \in Nodes : commitIdx[n] >= s =>
                (Len(log[n]) >= s /\ log[n][s] = committedLog[s])

SwitchoverSafety ==
    switchoverTarget # NoNode =>
        /\ role[switchoverFrom] # "primary"
        /\ leaseHolder # switchoverFrom
        /\ \A s \in 1..MaxLogLen :
            committedLog[s] # EmptyEntry =>
                (Len(log[switchoverTarget]) >= s /\ log[switchoverTarget][s] = committedLog[s])

Symmetry == Permutations(Nodes)
=============================================================================
