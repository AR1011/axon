//! Paxos leases in the World: a holder whose clock drifts, one starved of CPU, an acceptor whose wall clock steps back,
//! owners paused past their leases, an owner that restarts inside its own lease, a grant that arrives after its start
//! gave up, a holder suspended past its lease, reads of a restarted acceptor's warm-up from the test's thread, and a
//! lease watch across an acceptor's restart.
//! Then near links, kinds that are leased beside kinds that are not, and the first renewal of a node's first lease and
//! of a grant that answers late, and an early renewal that fails.
//! Keyed accounts write to a ledger fenced by the lease epoch, and a client keeps depositing throughout; tickers write
//! it on their own.
mod accounts;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use accounts::{
    NODES, Node, accounts, check, keys, leased, moved, no_stale_write, ops, owned_by, placed_on, start_ticker, stream,
    tickers,
};
use axon::{Actor, ActorSystem, Context};
use axon_cluster::{
    ActorProtocol, BoxFuture, CallError, Cluster, ClusterConfig, ClusterError, LeaseSnapshot, MemoryAuthority,
    MemoryDiscovery, MemoryLeases, Near, OwnershipAuthority, OwnershipError, PaxosConfig, PaxosLeases, Placement,
    Rejection, Reply, SpawnContext, SpawnRefusal, WireProtocol,
};
use axon_net::{LinkTimings, SharedSecret};
use axon_testkit::world::{Crash, Host, Wire, World, WorldConfig};
use axon_testkit::{check_seeds, seeds};
use bytes::Bytes;

#[test]
fn holders_at_plus_and_minus_5000_ppm_keep_their_leases_exclusive() {
    check_seeds(seeds(0..64), |seed| {
        let (mut w, ledger) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        w.drift("b", 5000);
        w.drift("c", -5000);
        let deposits = stream(&mut w, "a", Duration::from_secs(40), 0);
        w.run_for(Duration::from_secs(2));
        for holder in ["b", "c"] {
            // Nothing the holder sends arrives: its renewals stop, and its keys move once their leases run out on the
            // acceptors' clocks, while the holder counts its grace on its own. It also stops like SIGSTOP and resumes
            // on either side of the lease's end with deposits in its buffers, so only its fence, on its drifting
            // clock, keeps it from writing them after the next owner.
            let held = owned_by(&mut w, &keys(), holder);
            let others: Vec<_> = NODES.into_iter().filter(|n| *n != holder).collect();
            w.cut(&[holder], &others);
            let pause = Duration::from_millis(w.pick(4000..7000));
            w.pause(holder, pause);
            let cut = Duration::from_millis(w.pick(9000..12000));
            w.run_for(cut);
            w.heal();
            w.run_for(Duration::from_secs(5));
            moved(&w, &ledger, &held, seed, "a one-way cut");
        }
        w.join(deposits).unwrap();
        check(&mut w, &ledger, "drift", seed);
    })
    .unwrap();
}

#[test]
fn a_holder_starved_past_its_lease_stops_its_keys_before_another_nodes_epoch_writes() {
    check_seeds(seeds(0..64), |seed| {
        let (mut w, ledger) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        let deposits = stream(&mut w, "a", Duration::from_secs(35), 0);
        w.run_for(Duration::from_secs(2));
        let held = owned_by(&mut w, &keys(), "c");
        // Stepped once in 7 to 12 s: each time, what arrived meanwhile and every overdue timer run together.
        let one_in = w.pick(7000..12000) as u32;
        w.starve("c", one_in);
        w.run_for(Duration::from_secs(20));
        w.starve("c", 1);
        w.run_for(Duration::from_secs(8));
        moved(&w, &ledger, &held, seed, "starving its holder");
        w.join(deposits).unwrap();
        check(&mut w, &ledger, "starved", seed);
    })
    .unwrap();
}

#[test]
fn a_wall_step_back_on_an_acceptor_does_not_let_an_older_epoch_win() {
    check_seeds(seeds(0..64), |seed| {
        let (mut w, ledger) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        let deposits = stream(&mut w, "c", Duration::from_secs(35), 0);
        w.run_for(Duration::from_secs(2));
        let held = owned_by(&mut w, &keys(), "b");
        // A minute is more than an acceptor's restart wait: b's floor and its own epochs start below what it granted.
        w.step_wall("b", -60_000);
        w.crash("b", Crash::Process);
        w.run_for(Duration::from_secs(10));
        moved(&w, &ledger, &held, seed, "b's crash");
        w.restart("b");
        // b's keys come back once it has waited out its restart.
        w.run_for(Duration::from_secs(15));
        let wall = w.read("b", |_| axon::trace::unix_micros()).unwrap();
        let back = owned_by(&mut w, &keys(), "b");
        assert!(!back.is_empty(), "seed {seed}: no key came back to b\n{}", w.trace_tail(40));
        for (key, epoch) in &back {
            // Refused below the promises a and c made, b asked again above them, not from its clock.
            assert!(
                epoch.is_some_and(|e| e > wall),
                "seed {seed}: {key} came back to b at {epoch:?}, its clock {wall}"
            );
        }
        w.join(deposits).unwrap();
        check(&mut w, &ledger, "wall_step", seed);
    })
    .unwrap();
}

#[test]
fn every_op_answers_within_two_leases_of_a_paused_owners_resume() {
    check_seeds(seeds(0..64), |seed| {
        // The rig's smoke lease: a pause of a few leases is a few seconds.
        let lease = Duration::from_secs(2);
        let (mut w, ledger) = leased(WorldConfig { seed, ..WorldConfig::default() }, lease);
        // Pauses past the lease, as the rig's episodes: the victim's keys start on the others for their callers, its
        // actors are fenced as it resumes, and the keys go back to it. A node that took keys may be the next victim.
        let (mut pauses, mut at) = (Vec::new(), Duration::from_secs(2));
        for _ in 0..3 {
            let victim = NODES[w.pick(0..3) as usize];
            let d = Duration::from_millis(w.pick(3000..7000));
            pauses.push((victim, at, d));
            at += d + Duration::from_millis(w.pick(8000..14000));
        }
        let windows: Vec<_> = pauses.iter().map(|(_, on, d)| (*on, *on + *d)).collect();
        let calls: Vec<_> = (NODES.into_iter().enumerate())
            .map(|(i, from)| ops(&mut w, from, at, windows.clone(), (i as u64 + 1) << 40))
            .collect();
        let start = w.now();
        for (victim, on, d) in &pauses {
            w.run_for(start + *on - w.now());
            w.pause(victim, *d);
        }
        w.run_for(start + at - w.now());
        for (from, calls) in NODES.into_iter().zip(calls) {
            let (late, key, sent) = w.join(calls).unwrap();
            // Each caller asks the key's owner once it is back, and the node that took the key hands it back meanwhile.
            assert!(
                late <= lease * 2,
                "seed {seed}: pauses {pauses:?}: an op from {from} on {key} sent at {sent:?} ended {late:?} late\n{}",
                w.trace_tail(60)
            );
        }
        check(&mut w, &ledger, "paused_owners", seed);
    })
    .unwrap();
}

#[test]
fn a_grant_that_arrives_after_its_start_gave_up_leaves_nothing_held() {
    check_seeds(seeds(0..64), |seed| {
        // A round trip on b's slow links below fits an ask's patience (lease / 6), and a prepare and a propose outlast
        // a start (3 s).
        let lease = Duration::from_secs(15);
        let (mut w, ledger) = tickers(WorldConfig { seed, ..WorldConfig::default() }, lease);
        // Past the acceptors' restart wait.
        w.run_for(Duration::from_secs(18).saturating_sub(w.now()));
        let key = (0..).map(|k| format!("o{k}")).find(|k| placed_on(&mut w, "b", "eager", k).as_deref() == Some("b"));
        let key = key.expect("some key is b's");
        let slow = Wire { latency: Duration::from_secs(1), ..Wire::default() };
        for to in ["a", "c"] {
            w.wire("b", to, slow);
        }
        let start = w.now();
        assert_eq!(start_ticker(&mut w, "b", "eager", &key), None, "seed {seed}: the start outran the slow links");
        // The grant arrives after the start gave up.
        w.run_for(start + Duration::from_secs(6) - w.now());
        for to in ["a", "c"] {
            w.wire("b", to, Wire::default());
        }
        // Inside the hold that grant would leave, nothing renewing it: the acceptors let it go a lease after they
        // accepted it, about 18 s from `start`, whatever the fence of a start answered from it says.
        w.run_for(start + Duration::from_secs(15) - w.now());
        let again = start_ticker(&mut w, "b", "eager", &key);
        assert!(again.as_ref().is_some_and(|(on, _)| on == "b"), "seed {seed}: {key} started on {again:?}");
        // b sleeps past the end of that lease, while c or a restarts the key, and wakes inside the fence.
        w.pause("b", Duration::from_secs(10));
        w.run_for(Duration::from_secs(16));
        no_stale_write(&w, &ledger, seed);
        println!("world digest late_grant seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

#[test]
fn a_key_started_elsewhere_while_its_owner_restarted_goes_back_to_it() {
    check_seeds(seeds(0..64), |seed| {
        let (mut w, ledger) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        let deposits =
            [stream(&mut w, "a", Duration::from_secs(30), 0), stream(&mut w, "c", Duration::from_secs(30), 1 << 32)];
        w.run_for(Duration::from_secs(2));
        // Callers that see b gone ask a or c for its keys, and those wait out b's lease. b is back before the lease
        // ends, so a start that began without b ends with b in the view, where every caller now looks for the key.
        w.crash("b", Crash::Process);
        let down = Duration::from_millis(w.pick(1000..5000));
        w.run_for(down);
        w.restart("b");
        w.run_for(Duration::from_secs(20));
        for d in deposits {
            w.join(d).unwrap();
        }
        check(&mut w, &ledger, "owner_restart", seed);
    })
    .unwrap();
}

#[test]
fn a_restarted_acceptor_warms_up_on_its_own_clock_whichever_thread_reads_it() {
    check_seeds(seeds(0..8), |seed| {
        let (mut w, _) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        w.crash("b", Crash::Process);
        w.run_for(Duration::from_secs(1));
        w.restart("b");
        // Read from the test's thread, as a `run_until` predicate does, never inside b's runtime.
        let b = |w: &World<Node>| w.nodes().find(|(name, _)| *name == "b").map(|(_, n)| n.clone());
        let warming = |n: &Node| (n.leases.warming(), n.cluster.warming(), n.cluster.stats().warming);
        w.run_until("b booted", Duration::from_secs(10), |w| b(w).is_some());
        let node = b(&w).expect("booted");
        assert_eq!(warming(&node), (true, true, true), "seed {seed}: b does not warm up after its restart");
        let seed_server = node.seed.as_ref().expect("every node is a seed");
        let left = seed_server.stats().warm_up_left;
        w.run_for(Duration::from_secs(2));
        let later = seed_server.stats().warm_up_left;
        let two = Duration::from_secs(2);
        assert_eq!(left - later, two.min(left), "seed {seed}: the seed's warm-up left {left:?}, 2 s later {later:?}");
        // A little over one lease (6 s) after its start.
        w.run_until("b warmed up", Duration::from_secs(10), |_| warming(&node) == (false, false, false));
    })
    .unwrap();
}

#[test]
fn a_watch_across_an_acceptors_restart_parks_again_and_sees_the_next_change() {
    const KEY: &str = "coord/watched";
    // Takes the lease on c, writes `value` under it and lets it go: three changes on every acceptor.
    fn write(w: &mut World<Node>, value: &'static [u8]) {
        let task = w.spawn_on("c", move |n| async move {
            let client = n.cluster.leases().expect("paxos leases attached");
            let guard = client.acquire(KEY).await.unwrap();
            guard.set_value(Some(Bytes::from_static(value))).await.unwrap();
            guard.release().await.unwrap();
        });
        w.join(task).unwrap();
    }
    check_seeds(seeds(0..8), |seed| {
        let (mut w, _) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        // Past the acceptors' initial warm-up.
        w.run_for(Duration::from_secs(8).saturating_sub(w.now()));
        // a watches as `LeaseWatch::changed` does, counting its rounds and keeping its latest snapshot.
        let (rounds, stop) = (Rc::new(Cell::new(0u64)), Rc::new(Cell::new(false)));
        let last: Rc<RefCell<Option<LeaseSnapshot>>> = Rc::default();
        let watch = w.spawn_on("a", {
            let (rounds, last, stop) = (rounds.clone(), last.clone(), stop.clone());
            move |n| async move {
                while !stop.get() {
                    rounds.set(rounds.get() + 1);
                    let prev = last.borrow().clone();
                    // The longest an acceptor holds a watch.
                    if let Ok(snap) = n.leases.wait_change(KEY, prev.as_ref(), Duration::from_secs(5)).await {
                        *last.borrow_mut() = Some(snap);
                    }
                }
            }
        });
        // a's latest snapshot has the key free, holding `value`.
        let saw = |value: &[u8]| {
            last.borrow().as_ref().is_some_and(|s| s.holder.is_none() && s.value.as_deref() == Some(value))
        };
        write(&mut w, b"v1");
        w.run_until("a's watch saw v1", Duration::from_secs(10), |_| saw(b"v1"));
        // Long enough for a to note every acceptor's version of the key, b's above 0.
        w.run_for(Duration::from_secs(2));

        // b comes back from its log with the key, its version of it 0 again.
        w.crash("b", Crash::Process);
        w.run_for(Duration::from_secs(1));
        w.restart("b");
        let warm = |w: &World<Node>| w.read("b", |n| !n.leases.warming()).unwrap_or(false);
        w.run_until("b warmed up", Duration::from_secs(15), warm);
        // A round that b answers with its new version, then rounds that each wait out the hold.
        w.run_for(Duration::from_secs(6));
        let before = rounds.get();
        w.run_for(Duration::from_secs(20));
        let idle = rounds.get() - before;
        assert!(idle <= 8, "seed {seed}: {idle} watch rounds in 20 s with nothing changing, a 5 s hold each");

        write(&mut w, b"v2");
        w.run_until("a's watch saw v2", Duration::from_secs(1), |_| saw(b"v2"));
        stop.set(true);
        w.join(watch).unwrap();
        println!("world digest watch_restart seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

#[test]
fn a_holder_suspended_past_its_lease_wakes_and_writes_and_only_the_epoch_check_refuses_it() {
    check_seeds(seeds(0..16), |seed| {
        let (mut w, ledger) = tickers(WorldConfig { seed, ..WorldConfig::default() }, Duration::from_secs(6));
        // Past the acceptors' restart wait.
        w.run_for(Duration::from_secs(8).saturating_sub(w.now()));
        let key = (0..).map(|k| format!("o{k}")).find(|k| placed_on(&mut w, "a", "eager", k).as_deref() == Some("b"));
        let key = key.expect("some key is b's");
        let (on, old) = start_ticker(&mut w, "a", "eager", &key).expect("the ticker starts");
        assert_eq!(on, "b", "seed {seed}");
        let (name, old) = (format!("eager/{key}"), old.expect("leased"));
        // Past the lease and the time an eager key takes to start elsewhere. b's clocks stand still meanwhile, so it
        // wakes inside its fence, its ticker still running at the old epoch.
        let d = Duration::from_millis(w.pick(12_000..16_000));
        w.suspend("b", d);
        w.run_for(d);
        let now = ledger.epoch(&name);
        assert!(now > Some(old), "seed {seed}: {name} did not start elsewhere\n{}", w.trace_tail(40));
        w.run_for(Duration::from_secs(1));
        let refused = ledger.refused(&name);
        assert!(
            refused.iter().any(|(epoch, _)| *epoch == old),
            "seed {seed}: b wrote nothing at {old} after its wake, refused {refused:?}\n{}",
            w.trace_tail(40)
        );
        println!("world digest suspended seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

#[derive(Clone)]
struct Regional {
    cluster: Cluster,
    _system: ActorSystem,
}

/// The acceptors a, b and c share a region, d is in another: spec/wan.md § 14's near and far timings.
async fn regional(host: Host, discovery: MemoryDiscovery) -> Regional {
    let transport = host.transport(SharedSecret::new("at-least-16-bytes-long").unwrap());
    let system = ActorSystem::builder().runtime(host.runtime()).build().unwrap();
    let mut cfg = ClusterConfig::new(host.addr(), transport, discovery);
    // spec/wan.md § 9's far timings, on every link that is not near.
    cfg.transport.keepalive_interval = Duration::from_secs(1);
    cfg.transport.idle_timeout = Duration::from_secs(8);
    cfg.transport.connect_timeout = Duration::from_millis(3500);
    let region = if host.name() == "d" { "far" } else { "near" };
    cfg.labels.insert("region".into(), region.into());
    // spec/wan.md § 14's near timings, and its lease of 4 s: a hold of 3.76 s.
    cfg.near = Some(Near {
        label: "region".into(),
        timings: LinkTimings {
            // spec/wan.md § 14's near values: 0.5 s, 2 s, 0.5 s.
            keepalive: Duration::from_millis(500),
            idle: Duration::from_secs(2),
            connect: Duration::from_millis(500),
        },
    });
    let mut paxos = PaxosConfig::new(["a", "b", "c"]);
    // spec/wan.md § 14's near lease: a hold of 3.76 s, which the near idle of 2 s is within.
    paxos.lease = Duration::from_secs(4);
    paxos.store = Some(Arc::new(host.disk().dir("leases")));
    cfg.ownership = Some(Arc::new(PaxosLeases::new(paxos).unwrap()));
    Regional { cluster: Cluster::start(&system, cfg).await.unwrap(), _system: system }
}

/// Whether each link `from` holds to `to`, dialled and accepted, runs the near timings.
fn near(w: &World<Regional>, from: &str, to: &str) -> Vec<bool> {
    let rows = |n: &Regional| n.cluster.stats().engine.peers.into_iter().filter(|p| p.node == to).map(|p| p.near);
    w.read(from, |n| rows(n).collect()).unwrap_or_default()
}

fn reachable(w: &World<Regional>, from: &str, to: &str) -> bool {
    w.read(from, |n| n.cluster.view().get(to).is_some_and(|m| m.reachable)).unwrap_or(false)
}

/// The hold clamp is on near links only: a near peer cut off is unreachable within its near idle and connect, while a
/// far one cut as long keeps its session on the transport's 8 s, not the 3.76 s hold every link took without `near`.
#[test]
fn near_peers_run_the_near_timings_and_far_peers_the_transports() {
    check_seeds(seeds(0..16), |seed| {
        let (mut w, discovery) = (World::new(WorldConfig { seed, ..WorldConfig::default() }), MemoryDiscovery::new());
        for name in ["a", "b", "c", "d"] {
            let discovery = discovery.clone();
            w.add(name, move |host| regional(host, discovery.clone()));
        }
        for near in ["a", "b", "c"] {
            let far = Wire { latency: Duration::from_millis(40), jitter: Duration::from_millis(1), ..Wire::default() };
            w.wire(near, "d", far);
            w.wire("d", near, far);
        }
        w.run_until("every node lists the four", Duration::from_secs(30), |w| {
            w.nodes().count() == 4 && w.nodes().all(|(_, n)| n.cluster.view().members.len() == 4)
        });
        // Every node dials every other and is dialled by it once calls or leases cross: the acceptors renew, and a
        // probe from each node to each other opens what is left.
        for from in ["a", "b", "c", "d"] {
            for to in ["a", "b", "c", "d"].into_iter().filter(|to| *to != from) {
                let to = to.to_owned();
                let probe = move |n: Regional| async move { drop(n.cluster.control(&to, "probe", Bytes::new()).await) };
                w.block_on(from, probe).unwrap();
            }
        }
        w.run_for(Duration::from_secs(2));
        for (from, to, want) in [("a", "b", true), ("b", "a", true), ("a", "d", false), ("d", "a", false)] {
            let links = near(&w, from, to);
            assert!(!links.is_empty() && links.iter().all(|n| *n == want), "seed {seed}: {from} to {to}: {links:?}");
        }
        // Near: unreachable 2 to 2.5 s in, past its idle and a connect. Far: 8 s and 3.5 s, where the hold on every
        // link gave 3.76 s and 0.94 s.
        w.partition(&["a"], &["b", "d"]);
        w.run_for(Duration::from_secs(6));
        assert!(!reachable(&w, "a", "b"), "seed {seed}: a near peer cut for 6 s\n{}", w.trace_tail(30));
        assert!(reachable(&w, "a", "d"), "seed {seed}: a far peer cut for 6 s\n{}", w.trace_tail(30));
        w.run_for(Duration::from_secs(7));
        assert!(!reachable(&w, "a", "d"), "seed {seed}: a far peer cut for 13 s");
        w.heal();
    })
    .unwrap();
}

/// Nothing to call: its keys are only started.
struct Idle;

impl WireProtocol for Idle {
    type Message = ();
    type Reply = ();
    const ID: u64 = 0xA7;
    const SCHEMA: u16 = 1;

    fn encode((): ()) -> Result<Bytes, CallError> {
        Ok(Bytes::new())
    }

    fn decode_reply(_: Bytes) -> Result<(), CallError> {
        Ok(())
    }
}

impl ActorProtocol for Idle {
    type Mailbox = ();

    fn encode_reply((): ()) -> Result<Bytes, CallError> {
        Ok(Bytes::new())
    }

    fn decode(_: Bytes, _: Option<Reply<()>>) -> Result<(), Rejection> {
        Ok(())
    }
}

struct Still;

impl Actor for Still {
    type Message = ();
    type Error = ();

    fn on_message(&mut self, (): (), _: &mut Context<'_, Self>) -> Result<(), ()> {
        Ok(())
    }
}

#[derive(Clone)]
struct Keyed {
    cluster: Cluster,
    _system: ActorSystem,
}

const KEYED_LEASE: Duration = Duration::from_secs(2);

/// a, b and c, the acceptors, in region one; the rest in region two. Each hosts a leased kind and an unleased one,
/// except x, which has no authority and hosts nothing: only a caller.
async fn keyed(host: Host, discovery: MemoryDiscovery) -> Keyed {
    let transport = host.transport(SharedSecret::new("at-least-16-bytes-long").unwrap());
    let system = ActorSystem::builder().runtime(host.runtime()).build().unwrap();
    let mut cfg = ClusterConfig::new(host.addr(), transport, discovery);
    let (name, acceptors) = (host.name(), ["a", "b", "c"]);
    let region = if acceptors.contains(&name) { "one" } else { "two" };
    cfg.labels.insert("region".into(), region.into());
    if name != "x" {
        let mut paxos = PaxosConfig::new(acceptors);
        // A 2 s lease, so a holder cut from the acceptors can grant nothing within a few seconds.
        paxos.lease = KEYED_LEASE;
        paxos.store = Some(Arc::new(host.disk().dir("leases")));
        cfg.ownership = Some(Arc::new(PaxosLeases::new(paxos).unwrap()));
    }
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    if name != "x" {
        cluster.kind::<Idle>("leased").register(|_: &SpawnContext, _: Bytes| Ok(Still)).await.unwrap();
        cluster.kind::<Idle>("unleased").unleased().register(|_: &SpawnContext, _: Bytes| Ok(Still)).await.unwrap();
    }
    Keyed { cluster, _system: system }
}

fn keyed_world(seed: u64, names: &[&'static str]) -> World<Keyed> {
    let (mut w, discovery) = (World::new(WorldConfig { seed, ..WorldConfig::default() }), MemoryDiscovery::new());
    for name in names {
        let discovery = discovery.clone();
        w.add(name, move |host| keyed(host, discovery.clone()));
    }
    let hosts = names.iter().filter(|n| **n != "x").count();
    w.run_until("every node lists every host", Duration::from_secs(30), |w| {
        let listed = |n: &Keyed| n.cluster.view().members.iter().filter(|m| m.record.has_kind("leased")).count();
        w.nodes().count() == names.len() && w.nodes().all(|(_, n)| listed(n) == hosts)
    });
    // Past the acceptors' warm-up.
    w.run_for(KEYED_LEASE * 2);
    w
}

fn region_two() -> Placement {
    Placement::default().require("region", "two")
}

/// The nodes `from` would ask for `key`, in their order.
fn order(w: &mut World<Keyed>, from: &str, kind: &'static str, key: &str) -> Vec<String> {
    let key = key.to_owned();
    let order = w.block_on(from, move |n| async move {
        let view = n.cluster.view();
        let mut left = region_two().candidates(&view, kind);
        let mut order = Vec::new();
        while let Some(first) = axon_cluster::rendezvous(kind, &key, &left) {
            let id = first.record.id.clone();
            left.retain(|m| m.record.id != id);
            order.push(id);
        }
        order
    });
    order.unwrap()
}

/// Where `from` starts `key`, and its epoch.
fn start(
    w: &mut World<Keyed>,
    from: &str,
    kind: &'static str,
    key: &str,
) -> Result<(String, Option<u64>), ClusterError> {
    let key = key.to_owned();
    let placed = w.block_on(from, move |n| async move {
        let placed = n.cluster.get_or_spawn::<Idle>(kind, &key, Bytes::new(), &region_two()).await;
        placed.map(|r| (r.node().to_owned(), r.epoch()))
    });
    placed.unwrap()
}

/// d, a leased key's owner and holder, is cut from every acceptor: its renewals fail, its fence stops the key, and it
/// refuses the key `Isolated`. A caller with no authority of its own walks past d as one with an authority does, since
/// d advertises the kind leased: the next owner, e, takes the lease once it has run out.
#[test]
fn a_caller_without_an_authority_walks_past_a_leased_owner_cut_from_the_acceptors() {
    check_seeds(seeds(0..16), |seed| {
        let mut w = keyed_world(seed, &["a", "b", "c", "d", "e", "x"]);
        let key = (0..).map(|k| format!("k{k}")).find(|key| order(&mut w, "x", "leased", key) == ["d", "e"]).unwrap();
        let first = start(&mut w, "x", "leased", &key);
        assert!(first.as_ref().is_ok_and(|(on, _)| on == "d"), "seed {seed}: {key}: {first:?}");
        w.partition(&["d"], &["a", "b", "c"]);
        // Two leases: d's renewals have failed, and the acceptors let its lease go.
        w.run_for(KEYED_LEASE * 2);
        let placed = start(&mut w, "x", "leased", &key);
        assert!(
            placed.as_ref().is_ok_and(|(on, epoch)| on == "e" && epoch.is_some()),
            "seed {seed}: {key}: {placed:?}\n{}",
            w.trace_tail(40)
        );
    })
    .unwrap();
}

/// Region two, d and e, is cut from region one, where every acceptor is. Its unleased keys start there all the while,
/// placed by the view; its leased keys are refused `Isolated` until the cut heals.
#[test]
fn a_region_cut_from_the_acceptors_keeps_starting_its_unleased_keys_while_leased_ones_wait() {
    check_seeds(seeds(0..16), |seed| {
        let mut w = keyed_world(seed, &["a", "b", "c", "d", "e"]);
        // Leased keys on d and on e, whose renewals then fail.
        let (mut on_d, mut on_e) = (false, false);
        for k in 0.. {
            let held = start(&mut w, "d", "leased", &format!("held-{k}"));
            let on = held.unwrap_or_else(|e| panic!("seed {seed}: held-{k}: {e:?}")).0;
            (on_d, on_e) = (on_d || on == "d", on_e || on == "e");
            if on_d && on_e {
                break;
            }
        }
        w.partition(&["d", "e"], &["a", "b", "c"]);
        // Two leases: neither d nor e can grant.
        w.run_for(KEYED_LEASE * 2);
        for i in 0..8 {
            let key = format!("k{i}");
            let unleased = start(&mut w, "d", "unleased", &key);
            assert!(
                unleased.as_ref().is_ok_and(|(on, epoch)| (on == "d" || on == "e") && epoch.is_none()),
                "seed {seed}: unleased {key}: {unleased:?}"
            );
            let leased = start(&mut w, "d", "leased", &key);
            assert!(
                matches!(leased, Err(ClusterError::Spawn(SpawnRefusal::Isolated, _))),
                "seed {seed}: leased {key}: {leased:?}"
            );
        }
        w.heal();
        let mut leased = start(&mut w, "d", "leased", "k0");
        for _ in 0..20 {
            if leased.is_ok() {
                break;
            }
            w.run_for(Duration::from_millis(500));
            leased = start(&mut w, "d", "leased", "k0");
        }
        assert!(leased.as_ref().is_ok_and(|(_, epoch)| epoch.is_some()), "seed {seed}: once healed: {leased:?}");
    })
    .unwrap();
}

#[test]
fn fenced_lease_metadata_survives_failover_and_rejects_paused_stale_holder() {
    check_seeds(seeds(0..16), |seed| {
        let (mut w, _) = accounts(WorldConfig { seed, ..WorldConfig::default() });
        // Past the acceptors' initial warm-up.
        w.run_for(Duration::from_secs(8).saturating_sub(w.now()));

        // b acquires a standalone lease via Cluster::leases() and commits metadata v1.
        let acquire_b = w.spawn_on("b", |n| async move {
            let client = n.cluster.leases().expect("paxos leases attached");
            let guard = client.acquire("coord/state").await.unwrap();
            let epoch = guard.epoch();
            let seq = guard.set_value(Some(Bytes::from_static(b"v1"))).await.unwrap();
            (guard, epoch, seq)
        });
        let (guard_b, epoch_b, seq_b) = w.join(acquire_b).unwrap();
        assert_eq!(seq_b, 1, "seed {seed}");

        // Pause b past its lease so its renewals stop and acceptors free the key.
        w.pause("b", Duration::from_secs(10));
        w.run_for(Duration::from_secs(8));

        // a takes over the lease, observes v1 durably, and CAS-updates to v2.
        let takeover_a = w.spawn_on("a", |n| async move {
            let client = n.cluster.leases().expect("paxos leases attached");
            let (guard, prev) = client.acquire_with_value("coord/state").await.unwrap();
            let epoch = guard.epoch();
            let cas = guard
                .compare_and_set_value(Some(Bytes::from_static(b"v1")), Some(Bytes::from_static(b"v2")))
                .await
                .unwrap();
            (guard, epoch, prev, cas)
        });
        let (guard_a, epoch_a, prev_a, cas_a) = w.join(takeover_a).unwrap();
        assert!(epoch_a > epoch_b, "seed {seed}: epoch did not advance");
        assert_eq!(prev_a, Some(Bytes::from_static(b"v1")), "seed {seed}");
        assert_eq!(cas_a, axon_cluster::LeaseCasOutcome::Updated { epoch: epoch_a, seq: 1 }, "seed {seed}");

        // Let b resume and attempt a stale write on its old guard and directly on PaxosLeases.
        w.run_for(Duration::from_secs(3));
        let stale_b = w.spawn_on("b", move |n| async move {
            let r1 = guard_b.set_value(Some(Bytes::from_static(b"stale"))).await;
            let r2 = n.leases.set_value("coord/state", epoch_b, Some(Bytes::from_static(b"stale"))).await;
            (r1, r2)
        });
        let (r1, r2) = w.join(stale_b).unwrap();
        assert_eq!(r1, Err(axon_cluster::OwnershipError::Lost), "seed {seed}: stale guard write succeeded");
        assert_eq!(r2, Err(axon_cluster::OwnershipError::Lost), "seed {seed}: stale paxos write succeeded");

        // Final quorum read still observes a's v2.
        let check_c = w.spawn_on("c", |n| async move { n.cluster.leases().unwrap().get("coord/state").await.unwrap() });
        let snap = w.join(check_c).unwrap();
        assert_eq!(snap.holder.as_deref(), Some("a"), "seed {seed}");
        assert_eq!(snap.epoch, epoch_a, "seed {seed}");
        assert_eq!(snap.value, Some(Bytes::from_static(b"v2")), "seed {seed}");

        let release_a = w.spawn_on("a", move |_| async move { guard_a.release().await.unwrap() });
        w.join(release_a).unwrap();
        println!("world digest fenced_lease_meta seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

/// When the cluster asked for each grant and each renewal, on the node's clock.
#[derive(Default)]
struct Asked {
    granted: Vec<tokio::time::Instant>,
    renewed: Vec<tokio::time::Instant>,
    keys: Vec<String>,
}

/// How late the authority answers a grant (the first one at once when `first_on_time`), and each renewal, and how many
/// of the first renewals it refuses and how.
#[derive(Clone, Copy, Default)]
struct Slow {
    grant: Duration,
    renew: Duration,
    refused: usize,
    refuse: Refuse,
    first_on_time: bool,
}

/// A refused renewal is an error for every key, or an `Ok` that names each key with its error, as `PaxosLeases` answers
/// when a key's own round fails, or an `Ok` that renews every key but the last one asked for after the first, which it
/// names.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Refuse {
    #[default]
    Call,
    Keys,
    Last,
}

struct Timed {
    leases: MemoryAuthority,
    asked: Arc<parking_lot::Mutex<Asked>>,
    slow: Slow,
}

impl OwnershipAuthority for Timed {
    fn acquire(&self, key: &str) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        let mut asked = self.asked.lock();
        asked.granted.push(tokio::time::Instant::now());
        asked.keys.push(key.to_owned());
        let grant = if self.slow.first_on_time && asked.granted.len() == 1 { Duration::ZERO } else { self.slow.grant };
        drop(asked);
        let answer = self.leases.acquire(key);
        Box::pin(async move {
            tokio::time::sleep(grant).await;
            answer.await
        })
    }

    fn renew(&self) -> BoxFuture<'_, Result<Vec<(String, OwnershipError)>, OwnershipError>> {
        let mut asked = self.asked.lock();
        asked.renewed.push(tokio::time::Instant::now());
        // Refused as `PaxosLeases` refuses a renewal while another is still out: the next one may land.
        let refused = (asked.renewed.len() <= self.slow.refused).then(|| asked.keys.clone());
        drop(asked);
        let answer = (refused.is_none() || self.slow.refuse == Refuse::Last).then(|| self.leases.renew());
        Box::pin(async move {
            tokio::time::sleep(self.slow.renew).await;
            let why = || OwnershipError::Unavailable("a renewal is still out".into());
            match (answer, refused, self.slow.refuse) {
                (Some(answer), Some(keys), Refuse::Last) => answer.await.map(|mut failed| {
                    failed.extend(keys.into_iter().skip(1).last().map(|key| (key, why())));
                    failed
                }),
                (Some(answer), ..) => answer.await,
                (None, _, Refuse::Call) => Err(why()),
                (None, keys, Refuse::Keys | Refuse::Last) => {
                    Ok(keys.into_iter().flatten().map(|key| (key, why())).collect())
                }
            }
        })
    }

    fn release(&self, key: &str, epoch: u64) -> BoxFuture<'_, Result<(), OwnershipError>> {
        self.leases.release(key, epoch)
    }
}

#[derive(Clone)]
struct Renewing {
    cluster: Cluster,
    asked: Arc<parking_lot::Mutex<Asked>>,
    _system: ActorSystem,
}

/// A renewal a second: only the renew loop decides when one goes out.
const RENEW: Duration = Duration::from_secs(1);

async fn renewing(host: Host, grace: Duration, slow: Slow) -> Renewing {
    let transport = host.transport(SharedSecret::new("at-least-16-bytes-long").unwrap());
    let system = ActorSystem::builder().runtime(host.runtime()).build().unwrap();
    let mut cfg = ClusterConfig::new(host.addr(), transport, MemoryDiscovery::new());
    let asked = Arc::new(parking_lot::Mutex::new(Asked::default()));
    cfg.ownership = Some(Arc::new(Timed { leases: MemoryLeases::new().authority(), asked: asked.clone(), slow }));
    // A renewal a second, and the grace each test picks against it.
    cfg.lease_renew_interval = Some(RENEW);
    cfg.lease_grace = Some(grace);
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    cluster.kind::<Idle>("leased").register(|_: &SpawnContext, _: Bytes| Ok(Still)).await.unwrap();
    Renewing { cluster, asked, _system: system }
}

/// Node a takes one key at a point of its renew loop's interval that the seed picks, then runs for `after`. Returns
/// when it asked for the grant, when it sent each renewal, and the leases it lost.
fn one_key(
    seed: u64,
    grace: Duration,
    slow: Slow,
    after: Duration,
) -> (tokio::time::Instant, Vec<tokio::time::Instant>, u64) {
    let mut w = World::new(WorldConfig { seed, ..WorldConfig::default() });
    w.add("a", move |host| renewing(host, grace, slow));
    w.run_until("a starts", Duration::from_secs(10), |w| w.nodes().count() == 1);
    let wait = w.pick(0..1000);
    w.run_for(Duration::from_millis(wait));
    let start = w.block_on("a", |n| async move {
        n.cluster.get_or_spawn::<Idle>("leased", "k", Bytes::new(), &Placement::default()).await.map(|_| ())
    });
    assert!(matches!(start, Ok(Ok(()))), "seed {seed}: {start:?}");
    w.run_for(after);
    let (granted, renewed) = w
        .read("a", |n| {
            let asked = n.asked.lock();
            (asked.granted.clone(), asked.renewed.clone())
        })
        .unwrap();
    let [asked] = granted[..] else { panic!("seed {seed}: one grant, not {granted:?}") };
    let lost = w.read("a", |n| n.cluster.stats().leases_lost).unwrap();
    println!("world digest one_key seed {seed}: {:016x}", w.digest());
    (asked, renewed, lost)
}

/// A node that holds no lease waits for its renew loop's next tick. A key it takes meanwhile is renewed on that tick,
/// within one renew interval of its grant. Before the fix the tick went by what the loop had read before it waited,
/// nothing held, and the first renewal came one tick later, between one and two intervals after the grant. A lease's
/// deadline is `lease_grace` from its ask, 2.5 intervals, so a grant that took more than half an interval could lose
/// every key at that deadline: across regions at an 11 s lease, a node whose first grants took 2 s lost them all.
#[test]
fn a_key_taken_while_none_is_held_is_renewed_on_the_next_tick() {
    check_seeds(seeds(0..16), |seed| {
        // A grace ten times the interval: a renewal a tick late costs no key, so the test sees the tick.
        // Granted at its ask: a renewal sent at that same instant does not cover the key (`renew_ok` needs the grant
        // before the send), so the first that does comes after it.
        let (granted, renewed, lost) = one_key(seed, RENEW * 10, Slow::default(), RENEW * 3);
        let first = renewed.iter().find(|r| **r > granted);
        assert!(
            first.is_some_and(|r| *r - granted <= RENEW),
            "seed {seed}: granted at {granted:?}, renewed at {renewed:?}"
        );
        assert_eq!(lost, 0, "seed {seed}");
    })
    .unwrap();
}

/// A lease's deadline counts from its ask, so a grant that answers late leaves its key little of its grace: here
/// 0.6 s of 2.5 s, at a renewal a second that takes 0.5 s to answer. The key's first renewal goes out as soon as it is
/// granted, not at the loop's next tick, which can be an interval away. Before the fix it waited for that tick, and a
/// tick more than 0.1 s after the grant was answered past the deadline: the key was lost with no fault. Across regions
/// at an 11 s lease the same holds for a grant slower than 9.35 - 3.74 - 1.72 = 3.89 s (grace, an interval and a
/// renewal's slowest answer), inside one acquire round of 7.33 s. The early renewal is one, not one per tick.
#[test]
fn a_grant_that_answers_late_is_renewed_at_once() {
    check_seeds(seeds(0..16), |seed| {
        let slow = Slow { grant: Duration::from_millis(1900), renew: Duration::from_millis(500), ..Slow::default() };
        let after = RENEW * 5;
        let (asked, renewed, lost) = one_key(seed, RENEW * 5 / 2, slow, after);
        let first = renewed.first().map(|r| *r - asked);
        assert!(
            first.is_some_and(|r| r <= slow.grant + Duration::from_millis(10)),
            "seed {seed}: asked at {asked:?}, renewed at {renewed:?}"
        );
        assert_eq!(lost, 0, "seed {seed}");
        // A tick a second over `after`, the one at once, and a tick at either end.
        assert!(renewed.len() <= 7, "seed {seed}: {} renewals: {renewed:?}", renewed.len());
    })
    .unwrap();
}

/// A grant 2.1 s late at a 2.5 s grace leaves its key 0.4 s, and its early renewal is refused, for the whole call or
/// for the key alone, answered in 50 ms. The key's renewal is tried again a quarter interval after the refused one
/// went, 0.25 s, unless a tick comes first, and is answered 0.1 s before the deadline. Before the fix nothing armed it
/// again: the key waited for the next tick, anywhere in the interval after the grant, and a tick more than 0.35 s after
/// the grant was answered past the deadline, so the key was lost with no fault that lasted.
#[test]
fn an_early_renewal_that_fails_is_tried_again_a_quarter_interval_later() {
    check_seeds(seeds(0..16), |seed| {
        for refuse in [Refuse::Call, Refuse::Keys] {
            let grant = Duration::from_millis(2100);
            let slow = Slow { grant, renew: Duration::from_millis(50), refused: 1, refuse, ..Slow::default() };
            let (asked, renewed, lost) = one_key(seed, RENEW * 5 / 2, slow, RENEW * 5);
            let after: Vec<_> = renewed.iter().map(|r| *r - asked).collect();
            let why = format!("seed {seed}, {refuse:?} refused: renewed at {after:?} after the ask");
            assert_eq!(lost, 0, "{why}");
            let [refused, next, ..] = after[..] else { panic!("{why}") };
            assert!(refused <= grant + Duration::from_millis(10), "{why}");
            assert!(next - refused <= RENEW / 4 + Duration::from_millis(10), "{why}");
        }
    })
    .unwrap();
}

/// A key held on time keeps the renew loop renewing, and a second key granted 2.1 s late at a 2.5 s grace has its own
/// round refused in every renewal, as `PaxosLeases` names a key whose round fails. Its early renewal is tried again a
/// quarter interval apart only until its deadline, 2.5 s after it was asked; the key is lost then. In the 4 s after, the
/// loop renews on its ticks alone: at most 5 at a 1 s interval, where tries a quarter interval apart with no end would
/// make 16.
#[test]
fn an_early_renewal_that_keeps_failing_is_tried_again_only_until_its_deadline() {
    check_seeds(seeds(0..16), |seed| {
        let grant = Duration::from_millis(2100);
        let slow = Slow {
            grant,
            renew: Duration::from_millis(50),
            refused: usize::MAX,
            refuse: Refuse::Last,
            first_on_time: true,
        };
        let mut w = World::new(WorldConfig { seed, ..WorldConfig::default() });
        w.add("a", move |host| renewing(host, RENEW * 5 / 2, slow));
        w.run_until("a starts", Duration::from_secs(10), |w| w.nodes().count() == 1);
        for key in ["held", "late"] {
            let start = w.block_on("a", move |n| async move {
                n.cluster.get_or_spawn::<Idle>("leased", key, Bytes::new(), &Placement::default()).await.map(drop)
            });
            assert!(matches!(start, Ok(Ok(()))), "seed {seed}, {key}: {start:?}");
            w.run_for(RENEW * 3 / 2);
        }
        w.run_for(RENEW * 5);
        let (granted, renewed) = w
            .read("a", |n| {
                let asked = n.asked.lock();
                (asked.granted.clone(), asked.renewed.clone())
            })
            .unwrap();
        let [_, late] = granted[..] else { panic!("seed {seed}: two grants, not {granted:?}") };
        let deadline = late + RENEW * 5 / 2;
        let (from, to) = (deadline + Duration::from_millis(100), deadline + RENEW * 4 + Duration::from_millis(100));
        let after: Vec<_> = renewed.iter().filter(|r| (from..=to).contains(*r)).map(|r| *r - deadline).collect();
        println!("seed {seed}: {} renewals in the 4 s after the late key's deadline: {after:?}", after.len());
        assert!(after.len() <= 5, "seed {seed}: {} renewals after the deadline: {after:?}", after.len());
        assert_eq!(w.read("a", |n| n.cluster.stats().leases_lost).unwrap(), 1, "seed {seed}");
        println!("world digest early_until seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

/// Late grants that keep coming: 30 keys asked 100 ms apart, each granted 1.9 s later at a 2.5 s grace, and renewals
/// answered in 50 ms. Each grant wants a renewal at once, and each renewal costs the acceptors a log sync. An early
/// renewal goes at least a quarter interval after the last one sent and covers every grant before it, so while the
/// grants come there are at most four a second and the ticks. Before, each grant had a renewal of its own, back to
/// back: 30 in 2.9 s. No key is lost either way.
#[test]
fn late_grants_that_keep_coming_are_renewed_a_quarter_interval_apart() {
    check_seeds(seeds(0..16), |seed| {
        let slow = Slow { grant: Duration::from_millis(1900), renew: Duration::from_millis(50), ..Slow::default() };
        let mut w = World::new(WorldConfig { seed, ..WorldConfig::default() });
        w.add("a", move |host| renewing(host, RENEW * 5 / 2, slow));
        w.run_until("a starts", Duration::from_secs(10), |w| w.nodes().count() == 1);
        let starts: Vec<_> = (0..30u64)
            .map(|k| {
                w.spawn_on("a", move |n| async move {
                    tokio::time::sleep(Duration::from_millis(100 * k)).await;
                    let key = format!("k{k}");
                    n.cluster.get_or_spawn::<Idle>("leased", &key, Bytes::new(), &Placement::default()).await.map(drop)
                })
            })
            .collect();
        for start in starts {
            let started = w.join(start);
            assert!(matches!(started, Ok(Ok(()))), "seed {seed}: {started:?}");
        }
        w.run_for(RENEW * 3);
        let (granted, renewed) = w
            .read("a", |n| {
                let asked = n.asked.lock();
                (asked.granted.clone(), asked.renewed.clone())
            })
            .unwrap();
        assert_eq!(granted.len(), 30, "seed {seed}");
        let (from, to) = (granted[0] + slow.grant, granted[29] + slow.grant);
        let during: Vec<_> = renewed.iter().filter(|r| (from..=to).contains(*r)).map(|r| *r - from).collect();
        // One early renewal a quarter interval, a tick an interval, and one at either end.
        let most = (to - from).as_millis() / (RENEW / 4).as_millis() + (to - from).as_millis() / RENEW.as_millis() + 2;
        println!("seed {seed}: {} renewals in {:?}, at most {most}", during.len(), to - from);
        assert!(during.len() as u128 <= most, "seed {seed}: {} renewals in {:?}: {during:?}", during.len(), to - from);
        assert_eq!(w.read("a", |n| n.cluster.stats().leases_lost).unwrap(), 0, "seed {seed}");
        println!("world digest late_grants seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}
