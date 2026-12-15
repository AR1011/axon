use bytes::Bytes;

use super::*;
use crate::wire::{AppendReq, EntryKind, HardState, LogEntry, PreVoteReq, VoteReq};

fn voters(n: u32) -> VoterConfig {
    let list = (1..=n).map(|id| Voter::new(id, 1, format!("n{id}"))).collect();
    VoterConfig::normalized(1, list)
}

fn make_core(node_id: u32, n: u32, max_in_flight: usize) -> Core {
    Core::new(node_id, 1, max_in_flight, HardState::default(), voters(n), Vec::new())
}

#[test]
fn single_node_commits_barrier_and_proposals_on_local_durability() {
    let mut c = make_core(1, 1, 8);
    c.begin_candidate(10).unwrap();
    let barrier = c.become_primary(10).unwrap();
    assert_eq!(barrier.seq, 1);
    assert_eq!(barrier.kind, EntryKind::EpochStart);
    assert_eq!(c.commit_index(), 0);

    // Local WAL sync commits the EpochStart barrier immediately on a 1-node group.
    assert_eq!(c.on_primary_durable(1), Some(1));
    assert_eq!(c.commit_index(), 1);

    let e = c.propose_local(10, Bytes::from_static(b"hello")).unwrap();
    assert_eq!(e.seq, 2);
    assert_eq!(c.on_primary_durable(2), Some(2));
    assert_eq!(c.commit_index(), 2);
}

#[test]
fn epoch_start_barrier_prevents_direct_commit_of_prior_epoch_entries() {
    // 3-node group: node 1 starts with an uncommitted entry from epoch 5 at seq 1.
    let mut c = Core::new(
        1,
        1,
        8,
        HardState { current_epoch: 5, voted_for: None, incarnation: 1, snapshot_seq: 0, snapshot_epoch: 0 },
        voters(3),
        vec![5],
    );
    c.begin_candidate(10).unwrap();
    let barrier = c.become_primary(10).unwrap();
    assert_eq!(barrier.seq, 2);
    assert_eq!(barrier.epoch, 10);
    // Mark local durable through seq 2.
    assert_eq!(c.on_primary_durable(2), None);

    // Peer 2 first rejects seq 2 (needs seq 1), then acknowledges only seq 1 (prior epoch 5).
    // Must NOT advance commit_index directly!
    let SendPlan::Append { req_id: probe_id, start_seq, end_seq, .. } = c.plan_peer_send(2, true, 16).unwrap() else {
        panic!("expected append for barrier seq 2");
    };
    assert_eq!((start_seq, end_seq), (2, 2));
    let bt = c.on_append_resp(
        2,
        probe_id,
        &AppendResp {
            follower_id: 2,
            epoch: 10,
            success: false,
            match_seq: 0,
            conflict_seq: 1,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(bt, AppendRespOutcome::Backtracked { next_seq: 1 });

    let SendPlan::Append { req_id, .. } = c.plan_peer_send(2, false, 1).unwrap() else {
        panic!("expected append for seq 1");
    };
    let out = c.on_append_resp(
        2,
        req_id,
        &AppendResp {
            follower_id: 2,
            epoch: 10,
            success: true,
            match_seq: 1,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(out, AppendRespOutcome::Acked { match_seq: 1, committed: None });
    assert_eq!(c.commit_index(), 0, "prior-epoch entry must not commit before current-epoch barrier");

    // Once peer 2 acknowledges seq 2 (current epoch 10 barrier), commit jumps to 2 (indirectly committing seq 1).
    let plan2 = c.plan_peer_send(2, false, 16).unwrap();
    let req_id2 = match plan2 {
        SendPlan::Append { req_id, start_seq, end_seq, .. } => {
            assert_eq!((start_seq, end_seq), (2, 2));
            req_id
        }
        other => panic!("expected append for seq 2, got {other:?}"),
    };
    let out2 = c.on_append_resp(
        2,
        req_id2,
        &AppendResp {
            follower_id: 2,
            epoch: 10,
            success: true,
            match_seq: 2,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(out2, AppendRespOutcome::Acked { match_seq: 2, committed: Some(2) });
    assert_eq!(c.commit_index(), 2);
}

#[test]
fn five_node_group_requires_three_of_five_quorum() {
    let mut c = make_core(1, 5, 8);
    c.begin_candidate(7).unwrap();
    let _ = c.become_primary(7).unwrap();
    c.on_primary_durable(1);

    // 1 of 5 (self) -> not committed.
    assert_eq!(c.commit_index(), 0);

    // 2 of 5 (self + peer 2) -> still not committed.
    let SendPlan::Append { req_id: r2, .. } = c.plan_peer_send(2, true, 16).unwrap() else {
        panic!("expected append");
    };
    let out2 = c.on_append_resp(
        2,
        r2,
        &AppendResp {
            follower_id: 2,
            epoch: 7,
            success: true,
            match_seq: 1,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(out2, AppendRespOutcome::Acked { match_seq: 1, committed: None });
    assert_eq!(c.commit_index(), 0);

    // 3 of 5 (self + peer 2 + peer 3) -> committed!
    let SendPlan::Append { req_id: r3, .. } = c.plan_peer_send(3, true, 16).unwrap() else {
        panic!("expected append");
    };
    let out3 = c.on_append_resp(
        3,
        r3,
        &AppendResp {
            follower_id: 3,
            epoch: 7,
            success: true,
            match_seq: 1,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(out3, AppendRespOutcome::Acked { match_seq: 1, committed: Some(1) });
    assert_eq!(c.commit_index(), 1);
}

#[test]
fn sliding_window_pipelines_up_to_max_in_flight_after_probe() {
    let mut c = make_core(1, 3, 4);
    c.begin_candidate(3).unwrap();
    let _ = c.become_primary(3).unwrap();
    for i in 0..8u8 {
        c.propose_local(3, Bytes::from(vec![i])).unwrap();
    }
    c.on_primary_durable(9);

    // Initially probing: only 1 in-flight request allowed (starts at barrier seq 1).
    let SendPlan::Append { req_id: probe_id, start_seq, end_seq, .. } = c.plan_peer_send(2, true, 1).unwrap() else {
        panic!("expected probe append for seq 1");
    };
    assert_eq!((start_seq, end_seq), (1, 1));
    assert!(c.plan_peer_send(2, true, 1).is_none());

    // Once probe succeeds at seq 1, probing clears and up to max_in_flight = 4 batches pipeline concurrently.
    c.on_append_resp(
        2,
        probe_id,
        &AppendResp {
            follower_id: 2,
            epoch: 3,
            success: true,
            match_seq: 1,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    // Manually rewind next_seq for test? After ack match_seq=1, next_seq was 2 (since barrier was 1, next_default was 2).
    // Wait: become_primary sets next_default = barrier_seq + 1 = 2!
    let mut planned = Vec::new();
    while let Some(plan) = c.plan_peer_send(2, false, 1) {
        planned.push(plan);
    }
    assert_eq!(planned.len(), 4);
    for (i, plan) in planned.iter().enumerate() {
        let SendPlan::Append { start_seq, end_seq, .. } = plan else {
            panic!("expected append");
        };
        assert_eq!((*start_seq, *end_seq), (2 + i as u64, 2 + i as u64));
    }
}

#[test]
fn follower_truncates_divergent_suffix_and_fast_backtracks() {
    // Follower has uncommitted divergent entries from epoch 2 at seq 2, 3, 4.
    let mut follower = Core::new(
        2,
        1,
        8,
        HardState { current_epoch: 2, voted_for: Some(3), incarnation: 1, snapshot_seq: 0, snapshot_epoch: 0 },
        voters(3),
        vec![1, 2, 2, 2],
    );
    follower.note_lease(Some("n1"), 4);
    // Leader at epoch 4 probes at prev_seq=3, prev_epoch=3 -> conflict at epoch 2 starting at seq 2.
    let res = follower.handle_append(
        "n1",
        &mut AppendReq {
            epoch: 4,
            primary_id: 1,
            primary_incarnation: 1,
            prev_seq: 3,
            prev_epoch: 3,
            leader_commit: 1,
            entries: vec![],
        },
    );
    match res {
        AppendHandleResult::Reject { resp, write_meta, .. } => {
            assert!(!resp.success);
            assert_eq!(resp.conflict_seq, 2);
            assert_eq!(resp.conflict_epoch, 2);
            assert_eq!(write_meta.unwrap().current_epoch, 4);
        }
        other => panic!("expected reject, got {other:?}"),
    }

    // Leader now sends prev_seq=1, prev_epoch=1 with new entries at seq 2, 3 from epoch 4.
    let res2 = follower.handle_append(
        "n1",
        &mut AppendReq {
            epoch: 4,
            primary_id: 1,
            primary_incarnation: 1,
            prev_seq: 1,
            prev_epoch: 1,
            leader_commit: 3,
            entries: vec![
                LogEntry { seq: 2, epoch: 4, kind: EntryKind::Data, payload: Bytes::from_static(b"a") },
                LogEntry { seq: 3, epoch: 4, kind: EntryKind::Data, payload: Bytes::from_static(b"b") },
            ],
        },
    );
    match res2 {
        AppendHandleResult::Accept { truncate_after, append, match_seq, .. } => {
            assert_eq!(truncate_after, Some(1));
            assert_eq!(append.len(), 2);
            assert_eq!(match_seq, 3);
        }
        other => panic!("expected accept, got {other:?}"),
    }
    assert_eq!(follower.last_seq(), 3);
    assert_eq!(follower.epoch_at(2), Some(4));
    assert_eq!(follower.epoch_at(3), Some(4));
    assert_eq!(follower.on_follower_durable(3, 3), Some(3));
    assert_eq!(follower.commit_index(), 3);
}

#[test]
fn stale_candidate_is_rejected_by_pre_vote_and_vote() {
    let mut voter = Core::new(
        2,
        1,
        8,
        HardState { current_epoch: 5, voted_for: None, incarnation: 1, snapshot_seq: 0, snapshot_epoch: 0 },
        voters(3),
        vec![5, 5],
    );
    // Candidate with older epoch (4, 10) loses to (5, 2).
    let pv = voter.handle_pre_vote(
        "n3",
        &PreVoteReq { candidate_id: 3, candidate_incarnation: 1, epoch_hint: 6, last_log_epoch: 4, last_log_seq: 10 },
        true,
    );
    assert!(!pv.granted);

    // Formal vote also rejects stale log (5, 1) < (5, 2) even at higher epoch 6, while advancing voter's fence epoch!
    voter.note_lease(Some("n3"), 6);
    let vr = voter
        .handle_vote(
            "n3",
            &VoteReq { epoch: 6, candidate_id: 3, candidate_incarnation: 1, last_log_epoch: 5, last_log_seq: 1 },
        )
        .unwrap();
    assert!(!vr.resp.granted);
    assert_eq!(vr.resp.epoch, 6);
    assert_eq!(vr.write_meta.unwrap().current_epoch, 6);
    assert_eq!(voter.hard_state().voted_for, None);

    // Up-to-date candidate (5, 2) wins the vote for epoch 7, the lease's next.
    voter.note_lease(Some("n1"), 7);
    let vr2 = voter
        .handle_vote(
            "n1",
            &VoteReq { epoch: 7, candidate_id: 1, candidate_incarnation: 1, last_log_epoch: 5, last_log_seq: 2 },
        )
        .unwrap();
    assert!(vr2.resp.granted);
    assert_eq!(vr2.write_meta.unwrap().voted_for, Some(1));

    // Another candidate for the same epoch 7 holds no lease at it: nothing changes, nothing is answered.
    let vr3 = voter.handle_vote(
        "n3",
        &VoteReq { epoch: 7, candidate_id: 3, candidate_incarnation: 1, last_log_epoch: 5, last_log_seq: 5 },
    );
    assert_eq!(vr3, None);
    assert_eq!(voter.hard_state().voted_for, Some(1));
}

#[test]
fn learner_does_not_count_for_quorum_until_promoted_by_voter_config() {
    let mut c = make_core(1, 3, 8);
    c.begin_candidate(2).unwrap();
    let _ = c.become_primary(2).unwrap();
    c.on_primary_durable(1);

    let learner = Voter::new(4, 1, "n4");
    c.add_learner(learner.clone());
    let SendPlan::Append { req_id, .. } = c.plan_peer_send(4, true, 16).unwrap() else {
        panic!("expected learner append");
    };
    let out = c.on_append_resp(
        4,
        req_id,
        &AppendResp {
            follower_id: 4,
            epoch: 2,
            success: true,
            match_seq: 1,
            conflict_seq: 0,
            conflict_epoch: 0,
            need_snapshot: false,
        },
    );
    assert_eq!(out, AppendRespOutcome::Acked { match_seq: 1, committed: None });
    assert_eq!(c.commit_index(), 0, "learner must not count toward voter quorum");

    // Promote learner 4 replacing voter 3: now {1, 2, 4} has quorum {1, 4} -> commits!
    let next_cfg = VoterConfig::normalized(2, vec![Voter::new(1, 1, "n1"), Voter::new(2, 1, "n2"), learner]);
    assert_eq!(c.apply_voter_config(next_cfg), Some(1));
    assert_eq!(c.commit_index(), 1);
}

#[test]
fn non_contiguous_append_rejects_without_mutating_log() {
    let mut follower = Core::new(
        2,
        1,
        8,
        HardState { current_epoch: 2, voted_for: None, incarnation: 1, snapshot_seq: 0, snapshot_epoch: 0 },
        voters(3),
        vec![1, 2, 2],
    );
    // Entry 2 conflicts (would truncate seq 2..=3) while entry 3 has a gap (seq 5 instead of 3).
    // Core must reject cleanly without partially truncating or appending.
    follower.note_lease(Some("n1"), 4);
    let res = follower.handle_append(
        "n1",
        &mut AppendReq {
            epoch: 4,
            primary_id: 1,
            primary_incarnation: 1,
            prev_seq: 1,
            prev_epoch: 1,
            leader_commit: 1,
            entries: vec![
                LogEntry { seq: 2, epoch: 4, kind: EntryKind::Data, payload: Bytes::from_static(b"a") },
                LogEntry { seq: 5, epoch: 4, kind: EntryKind::Data, payload: Bytes::from_static(b"gap") },
            ],
        },
    );
    assert!(matches!(res, AppendHandleResult::Reject { .. }));
    assert_eq!(follower.last_seq(), 3);
    assert_eq!(follower.epoch_at(2), Some(2));
    assert_eq!(follower.epoch_at(3), Some(2));
}

#[test]
fn rollback_unpersisted_truncates_only_above_local_durable_seq() {
    let mut c = make_core(1, 3, 8);
    c.begin_candidate(5).unwrap();
    let barrier = c.become_primary(5).unwrap();
    assert_eq!(barrier.seq, 1);
    c.on_primary_durable(1);

    let e2 = c.propose_local(5, Bytes::from_static(b"two")).unwrap();
    let e3 = c.propose_local(5, Bytes::from_static(b"three")).unwrap();
    assert_eq!((e2.seq, e3.seq), (2, 3));
    assert_eq!(c.last_seq(), 3);

    // Rolling back to 0 must stop at local_durable_seq (1), removing only unpersisted seqs 2..=3.
    c.rollback_unpersisted(0);
    assert_eq!(c.last_seq(), 1);
    assert_eq!(c.epoch_at(1), Some(5));
    assert_eq!(c.epoch_at(2), None);
}

fn ok_resp(follower_id: u32, epoch: u64, match_seq: u64) -> AppendResp {
    AppendResp {
        follower_id,
        epoch,
        success: true,
        match_seq,
        conflict_seq: 0,
        conflict_epoch: 0,
        need_snapshot: false,
    }
}

/// A 3-node primary at epoch 10 holding the barrier and `n` entries, durable and acknowledged by peer 2 only.
fn primary_with(n: u64) -> Core {
    let mut c = make_core(1, 3, 8);
    c.begin_candidate(10).unwrap();
    c.become_primary(10).unwrap();
    for i in 0..n {
        c.propose_local(10, Bytes::from(format!("p{i}"))).unwrap();
    }
    let last = c.last_seq();
    c.on_primary_durable(last);
    let Some(SendPlan::Append { req_id, end_seq, .. }) = c.plan_peer_send(2, true, 1024) else {
        panic!("expected an append to peer 2");
    };
    assert_eq!(end_seq, last);
    assert!(matches!(c.on_append_resp(2, req_id, &ok_resp(2, 10, last)), AppendRespOutcome::Acked { .. }));
    assert_eq!(c.commit_index(), last);
    c
}

fn follower(snapshot_seq: u64, snapshot_epoch: u64, entry_epochs: Vec<u64>) -> Core {
    let hard = HardState { current_epoch: 10, voted_for: None, incarnation: 1, snapshot_seq, snapshot_epoch };
    let mut c = Core::new(2, 1, 8, hard, voters(3), entry_epochs);
    c.note_lease(Some("n1"), 10);
    c
}

fn entries(epoch: u64, seqs: std::ops::RangeInclusive<u64>) -> Vec<LogEntry> {
    seqs.map(|seq| LogEntry { seq, epoch, kind: EntryKind::Data, payload: Bytes::new() }).collect()
}

fn append(prev_seq: u64, prev_epoch: u64, entries: Vec<LogEntry>) -> AppendReq {
    AppendReq { epoch: 10, primary_id: 1, primary_incarnation: 1, prev_seq, prev_epoch, leader_commit: 0, entries }
}

#[test]
fn compact_to_moves_the_floor_up_through_applied_entries_only() {
    let mut c = primary_with(5);
    assert_eq!(c.compact_to(3), Err(ReplError::NotApplied { seq: 3, applied: 0 }), "nothing applied yet");
    c.set_applied_index(4);
    assert_eq!(c.compact_to(5), Err(ReplError::NotApplied { seq: 5, applied: 4 }));

    let hard = c.compact_to(3).unwrap().expect("the floor moved");
    assert_eq!((hard.snapshot_seq, hard.snapshot_epoch, hard.current_epoch), (3, 10, 10));
    assert_eq!((c.log_floor(), c.hard_state().snapshot_epoch, c.hard_state()), (3, 10, hard));
    assert_eq!(c.entry_epochs.len(), 3, "the compacted entries' epochs go");
    assert_eq!((c.epoch_at(3), c.epoch_at(2), c.epoch_at(6)), (Some(10), None, Some(10)));
    assert_eq!((c.last_seq(), c.last_epoch()), (6, 10));
    assert_eq!((c.compact_to(3), c.compact_to(1)), (Ok(None), Ok(None)), "at or below the floor, nothing");

    c.set_applied_index(6);
    assert_eq!(c.compact_to(7), Err(ReplError::NotApplied { seq: 7, applied: 6 }));
    assert_eq!(c.compact_to(6).unwrap().map(|h| h.snapshot_seq), Some(6));
    assert!(c.entry_epochs.is_empty());
    assert_eq!((c.last_seq(), c.last_epoch(), c.epoch_at(6)), (6, 10, Some(10)));
    assert_eq!(c.propose_local(10, Bytes::from_static(b"next")).unwrap().seq, 7);

    // A follower compacts only what it holds durably, however far the primary has committed.
    let mut f = follower(0, 0, vec![]);
    let AppendHandleResult::Accept { .. } = f.handle_append("n1", &mut append(0, 0, entries(10, 1..=4))) else {
        panic!("expected the entries");
    };
    f.on_follower_durable(2, 4);
    f.set_applied_index(4);
    assert_eq!(f.compact_to(3), Err(ReplError::NotApplied { seq: 3, applied: 2 }));
    assert_eq!(f.compact_to(2).unwrap().map(|h| (h.snapshot_seq, h.snapshot_epoch)), Some((2, 10)));
}

#[test]
fn a_peer_below_the_floor_gets_one_snapshot_at_a_time_and_retries_on_a_tick() {
    let mut c = primary_with(5);
    c.set_applied_index(6);
    c.compact_to(6).unwrap();

    // Peer 3 never answered: it needs entry 1, which is gone.
    let Some(SendPlan::NeedSnapshot { req_id, epoch, snapshot_seq, snapshot_epoch }) = c.plan_peer_send(3, false, 16)
    else {
        panic!("expected a snapshot for peer 3");
    };
    assert_eq!((epoch, snapshot_seq, snapshot_epoch), (10, 6, 10));
    assert_eq!(c.plan_peer_send(3, true, 16), None, "one snapshot in flight, not one per tick");
    assert_eq!(c.plan_peer_send(3, false, 16), None);

    // A failed RPC waits for the next heartbeat tick, not the next entry.
    c.on_peer_rpc_error(3, req_id);
    assert_eq!(c.plan_peer_send(3, false, 16), None);
    let Some(SendPlan::NeedSnapshot { req_id, .. }) = c.plan_peer_send(3, true, 16) else {
        panic!("expected a retry on the tick");
    };
    // So does a follower that took no snapshot.
    assert_eq!(c.on_snapshot_resp(3, req_id, None), None);
    assert_eq!(c.plan_peer_send(3, false, 16), None);
    let Some(SendPlan::NeedSnapshot { req_id, .. }) = c.plan_peer_send(3, true, 16) else {
        panic!("expected a retry on the tick");
    };
    assert_eq!(c.on_snapshot_resp(3, req_id + 100, Some(6)), None, "an answer to another request changes nothing");
    assert_eq!(c.plan_peer_send(3, true, 16), None);

    c.on_snapshot_resp(3, req_id, Some(6));
    let peer = c.peer(3).unwrap();
    assert_eq!((peer.match_seq, peer.next_seq, peer.snapshot), (6, 7, SnapshotSend::Idle));
    let Some(SendPlan::Heartbeat { prev_seq, prev_epoch, .. }) = c.plan_peer_send(3, false, 16) else {
        panic!("expected the commit index to go out");
    };
    assert_eq!((prev_seq, prev_epoch), (6, 10), "the follower's log goes on from the floor");
    c.propose_local(10, Bytes::from_static(b"live")).unwrap();
    c.on_primary_durable(7);
    let heartbeat = c.peer(3).unwrap().in_flight[0].0;
    c.on_append_resp(3, heartbeat, &ok_resp(3, 10, 6));
    let Some(SendPlan::Append { prev_seq, start_seq, .. }) = c.plan_peer_send(3, false, 16) else {
        panic!("expected live entries after the snapshot");
    };
    assert_eq!((prev_seq, start_seq), (6, 7));
}

#[test]
fn a_backtrack_below_the_floor_leads_to_a_snapshot() {
    let mut c = primary_with(5);
    c.set_applied_index(6);
    c.compact_to(4).unwrap();
    c.propose_local(10, Bytes::from_static(b"more")).unwrap();
    c.on_primary_durable(7);
    let Some(SendPlan::Append { req_id, start_seq, .. }) = c.plan_peer_send(2, false, 16) else {
        panic!("expected an append to peer 2");
    };
    assert_eq!(start_seq, 7);
    // Peer 2 lost its log: it holds nothing past entry 2.
    let lost = AppendResp { success: false, match_seq: 0, conflict_seq: 3, conflict_epoch: 0, ..ok_resp(2, 10, 0) };
    assert_eq!(c.on_append_resp(2, req_id, &lost), AppendRespOutcome::Backtracked { next_seq: 3 });
    assert!(matches!(c.plan_peer_send(2, false, 16), Some(SendPlan::NeedSnapshot { snapshot_seq: 4, .. })));

    // An epoch whose last entry is at the floor backtracks to the floor, not into the compacted entries.
    let mut c = Core::new(1, 1, 8, follower(4, 7, vec![]).hard_state(), voters(3), vec![]);
    c.begin_candidate(11).unwrap();
    c.become_primary(11).unwrap();
    c.on_primary_durable(5);
    let Some(SendPlan::Append { req_id, .. }) = c.plan_peer_send(2, true, 16) else { panic!("expected a probe") };
    let conflict = AppendResp { success: false, match_seq: 0, conflict_seq: 6, conflict_epoch: 7, ..ok_resp(2, 11, 0) };
    assert_eq!(c.on_append_resp(2, req_id, &conflict), AppendRespOutcome::Backtracked { next_seq: 5 });
}

#[test]
fn an_append_reaching_below_the_follower_floor_neither_lowers_the_match_nor_the_floor() {
    let mut f = follower(5, 10, vec![10, 10]);
    let accepted = |r: AppendHandleResult| match r {
        AppendHandleResult::Accept { match_seq, truncate_after, append, .. } => {
            (match_seq, truncate_after, append.iter().map(|e| e.seq).collect::<Vec<_>>())
        }
        AppendHandleResult::Reject { resp, .. } => panic!("rejected: {resp:?}"),
        AppendHandleResult::Unverified => panic!("unverified"),
    };
    assert_eq!(accepted(f.handle_append("n1", &mut append(2, 10, entries(10, 3..=6)))), (6, None, vec![]));
    assert_eq!(
        accepted(f.handle_append("n1", &mut append(1, 3, entries(10, 2..=3)))),
        (5, None, vec![]),
        "an old batch"
    );
    assert_eq!(
        accepted(f.handle_append("n1", &mut append(0, 0, vec![]))),
        (5, None, vec![]),
        "a heartbeat from the start"
    );
    // Entries at or below the floor are committed: another epoch there is not a conflict.
    assert_eq!(accepted(f.handle_append("n1", &mut append(3, 9, entries(4, 4..=5)))), (5, None, vec![]));
    assert_eq!(accepted(f.handle_append("n1", &mut append(4, 10, entries(10, 5..=8)))), (8, None, vec![8]));
    assert_eq!((f.log_floor(), f.hard_state().snapshot_epoch, f.last_seq()), (5, 10, 8));
    // At the floor the epoch must match.
    assert!(matches!(f.handle_append("n1", &mut append(5, 9, vec![])), AppendHandleResult::Reject { .. }));
}

#[test]
fn install_snapshot_takes_the_primary_floor_and_keeps_only_a_suffix_that_continues_it() {
    // A lagging follower holds entries 1..=2 of epoch 3; the primary's floor is 5 of epoch 10, and the application's
    // snapshot covers 7.
    let mut f = follower(0, 0, vec![3, 3]);
    assert_eq!(f.install_snapshot(5, 10, 4), None, "a snapshot below the floor cannot fill the gap");
    let installed = f.install_snapshot(5, 10, 7).expect("installed");
    assert_eq!((installed.hard.snapshot_seq, installed.hard.snapshot_epoch, installed.truncate), (5, 10, false));
    assert_eq!((f.last_seq(), f.last_epoch(), f.local_durable_seq()), (5, 10, 5));
    assert_eq!((f.commit_index(), f.applied_index()), (5, 7), "entries 6 and 7 come from the primary, unapplied");
    assert_eq!(f.install_snapshot(5, 10, 9), None, "at the floor, nothing");
    let AppendHandleResult::Accept { match_seq, append: got, .. } =
        f.handle_append("n1", &mut append(5, 10, entries(10, 6..=8)))
    else {
        panic!("expected the entries after the floor");
    };
    assert_eq!((match_seq, got.len()), (8, 3));
    assert_eq!(f.on_follower_durable(8, 8), Some(8));
    assert_eq!((f.commit_index(), f.applied_index()), (8, 7));

    // A suffix that does not continue the primary's floor goes; one that does stays.
    let mut f = follower(0, 0, vec![3; 6]);
    let installed = f.install_snapshot(5, 10, 5).expect("installed");
    assert!(installed.truncate);
    assert_eq!((f.last_seq(), f.last_epoch()), (5, 10));
    let mut f = follower(0, 0, vec![10; 7]);
    f.on_follower_durable(7, 0);
    let installed = f.install_snapshot(5, 10, 5).expect("installed");
    assert!(!installed.truncate);
    assert_eq!((f.last_seq(), f.local_durable_seq(), f.entry_epochs.len()), (7, 7, 2));
}

#[test]
fn only_the_member_holding_the_lease_at_an_epoch_leads_a_follower_there() {
    // Follower 2 holds entries 1..=2 of epoch 10 from n1, which holds the lease at 10.
    let mut f = follower(0, 0, vec![10, 10]);
    let forged = |epoch: u64, primary_id: u32| AppendReq {
        epoch,
        primary_id,
        primary_incarnation: 1,
        prev_seq: 2,
        prev_epoch: 10,
        leader_commit: 3,
        entries: entries(epoch, 3..=3),
    };
    let unchanged = |f: &Core| (f.current_epoch(), f.last_seq(), f.commit_index(), f.role());
    let before = unchanged(&f);
    assert_eq!(before, (10, 2, 0, ReplRole::Follower { primary: None, epoch: 10 }));

    // A member that is no voter, claiming a voter's id or none, at a far higher epoch or the lease's.
    for (from, id, epoch) in [("m4", 99, 1_000_000_010), ("m4", 1, 10), ("m4", 3, 10), ("m4", 99, u64::MAX)] {
        let mut req = forged(epoch, id);
        assert_eq!(f.handle_append(from, &mut req), AppendHandleResult::Unverified, "{from} as {id} at {epoch}");
        assert_eq!(req.entries.len(), 1, "an unverified request is left as it came");
        assert_eq!(unchanged(&f), before);
    }
    // A voter whose session is not the one its message names, and a voter that holds no lease at the epoch.
    for (from, id, epoch) in [("n3", 1, 10), ("n3", 3, 10), ("n3", 3, 11), ("n1", 1, 11)] {
        assert_eq!(f.handle_append(from, &mut forged(epoch, id)), AppendHandleResult::Unverified, "{from} at {epoch}");
        assert_eq!(unchanged(&f), before);
    }
    // Nor a vote, at the largest epoch from a member, or at the lease's epoch from a voter that does not hold it.
    let vote = |epoch, candidate_id| VoteReq {
        epoch,
        candidate_id,
        candidate_incarnation: 1,
        last_log_epoch: u64::MAX,
        last_log_seq: u64::MAX,
    };
    assert_eq!(f.handle_vote("m4", &vote(u64::MAX, 99)), None);
    assert_eq!(f.handle_vote("m4", &vote(u64::MAX, 3)), None);
    assert_eq!(f.handle_vote("n3", &vote(u64::MAX, 3)), None);
    assert_eq!(f.handle_vote("n3", &vote(10, 3)), None);
    assert_eq!((unchanged(&f), f.hard_state().voted_for), (before, None));
    let pv =
        PreVoteReq { candidate_id: 99, candidate_incarnation: 1, epoch_hint: 11, last_log_epoch: 11, last_log_seq: 9 };
    assert!(!f.handle_pre_vote("m4", &pv, true).granted);
    assert!(!f.handle_pre_vote("n3", &pv, true).granted, "n3 is the voter 3, not 99");
    assert!(f.handle_pre_vote("n3", &PreVoteReq { candidate_id: 3, ..pv }, true).granted);

    // The holder at the lease's epoch leads; at one past it, not until the lease shows that epoch.
    let AppendHandleResult::Accept { append, match_seq, .. } = f.handle_append("n1", &mut forged(10, 1)) else {
        panic!("expected the holder's entry");
    };
    assert_eq!((append.len(), match_seq, f.role()), (1, 3, ReplRole::Follower { primary: Some(1), epoch: 10 }));
    assert_eq!(f.handle_append("n1", &mut forged(11, 1)), AppendHandleResult::Unverified);
    f.note_lease(Some("n1"), 11);
    assert!(matches!(f.handle_append("n1", &mut forged(11, 1)), AppendHandleResult::Accept { .. }));
    assert_eq!(f.current_epoch(), 11);
    // An older or lapsed report of the lease does not take it back.
    f.note_lease(Some("n3"), 10);
    f.note_lease(None, 11);
    assert!(!matches!(f.handle_append("n1", &mut forged(11, 1)), AppendHandleResult::Unverified));

    // A primary that replaced itself out of the voters still leads while it holds the lease, under no voter's id.
    f.note_lease(Some("n9"), 12);
    assert_eq!(f.handle_append("n9", &mut forged(12, 3)), AppendHandleResult::Unverified, "3 is n3");
    assert!(matches!(f.handle_append("n9", &mut forged(12, 9)), AppendHandleResult::Accept { .. }));
    assert_eq!(f.current_epoch(), 12);

    // A backed primary's entries are of its epoch or older.
    let mut ahead = AppendReq { prev_seq: 0, prev_epoch: 0, entries: entries(13, 1..=1), ..forged(12, 9) };
    let AppendHandleResult::Reject { resp, .. } = f.handle_append("n9", &mut ahead) else {
        panic!("expected a reject")
    };
    assert_eq!((resp.success, f.epoch_at(1)), (false, Some(10)));

    // A quorum read that names no holder still shows the epoch: a voter may lead at it, not one past it, and a member
    // outside the voters, unnamed, not at all.
    f.note_lease(None, 13);
    assert_eq!(f.handle_append("n9", &mut forged(13, 9)), AppendHandleResult::Unverified);
    assert_eq!(f.handle_append("n3", &mut forged(14, 3)), AppendHandleResult::Unverified);
    assert!(matches!(f.handle_append("n3", &mut forged(13, 3)), AppendHandleResult::Accept { .. }));
    assert_eq!((f.current_epoch(), f.role()), (13, ReplRole::Follower { primary: Some(3), epoch: 13 }));
}

#[test]
fn an_epoch_no_lease_showed_is_never_remembered_and_one_stored_before_gives_way() {
    // A primary at 10: answers above the lease's epoch neither end its term nor move its epoch.
    let mut c = primary_with(0);
    for epoch in [u64::MAX, 11] {
        let Some(SendPlan::Heartbeat { req_id, .. }) = c.plan_peer_send(2, true, 16) else { panic!("a heartbeat") };
        let resp = AppendResp { success: false, ..ok_resp(2, epoch, 0) };
        assert_eq!(c.on_append_resp(2, req_id, &resp), AppendRespOutcome::Ignored, "{epoch}");
        assert_eq!((c.current_epoch(), c.role()), (10, ReplRole::Primary { epoch: 10 }));
        assert!(c.peer(2).unwrap().in_flight.is_empty(), "taken as a failed call, retried");
    }
    c.note_lease(Some("n2"), 11);
    let Some(SendPlan::Heartbeat { req_id, .. }) = c.plan_peer_send(2, true, 16) else { panic!("a heartbeat") };
    let out = c.on_append_resp(2, req_id, &AppendResp { success: false, ..ok_resp(2, 11, 0) });
    assert!(matches!(out, AppendRespOutcome::StepDown { new_epoch: 11, hard } if hard.current_epoch == 11));
    assert_eq!((c.step_down(Some(u64::MAX), None), c.hear_epoch(12), c.current_epoch()), (None, Heard::Unbacked, 11));

    // A replica that stored the largest epoch before the bound, voted for a node that is no voter.
    let stored =
        HardState { current_epoch: u64::MAX, voted_for: Some(99), incarnation: 1, snapshot_seq: 0, snapshot_epoch: 0 };
    let mut f = Core::new(2, 1, 8, stored, voters(3), vec![10, 10]);
    let pv =
        PreVoteReq { candidate_id: 1, candidate_incarnation: 1, epoch_hint: 0, last_log_epoch: 10, last_log_seq: 2 };
    assert!(f.handle_pre_vote("n1", &pv, true).granted, "epochs are not compared");
    f.note_lease(Some("n1"), 12);
    let heartbeat = |epoch| AppendReq {
        epoch,
        primary_id: 1,
        primary_incarnation: 1,
        prev_seq: 2,
        prev_epoch: 10,
        leader_commit: 2,
        entries: vec![],
    };
    assert_eq!(f.handle_append("n1", &mut heartbeat(12)), AppendHandleResult::Unverified, "below an ungranted epoch");
    // A read that names no holder proves nothing; a held lease is the newest grant, so the stored epoch gives way.
    assert_eq!(f.lease_read(None, 12), None);
    let hard = f.lease_read(Some("n1"), 12).expect("written back");
    assert_eq!((hard.current_epoch, hard.voted_for), (12, None));
    assert!(matches!(f.handle_append("n1", &mut heartbeat(12)), AppendHandleResult::Accept { .. }));
    assert_eq!(f.lease_read(Some("n1"), 12), None, "at the bound, nothing");

    // Not below the log's last entry, nor below what an earlier read showed.
    let mut f = Core::new(2, 1, 8, stored, voters(3), vec![10, 20]);
    assert_eq!(f.lease_read(Some("n1"), 15).map(|h| h.current_epoch), Some(20));
    let mut f = Core::new(2, 1, 8, HardState { current_epoch: 13, ..stored }, voters(3), vec![10]);
    f.note_lease(Some("n3"), 13);
    assert_eq!(f.lease_read(Some("n1"), 12), None, "a read older than what this replica saw");
    assert_eq!(f.current_epoch(), 13);

    // A grant is the newest epoch: it replaces one no read backed, unless the log holds an entry at or above it.
    let mut f = Core::new(2, 1, 8, stored, voters(3), vec![10]);
    let hard = f.begin_candidate(12).unwrap();
    assert_eq!((hard.current_epoch, hard.voted_for, f.role()), (12, Some(2), ReplRole::Candidate { epoch: 12 }));
    let mut f = Core::new(2, 1, 8, stored, voters(3), vec![12]);
    assert_eq!(f.begin_candidate(12), Err(ReplError::Fenced));
    let mut f = Core::new(2, 1, 8, HardState { current_epoch: 13, ..stored }, voters(3), vec![10]);
    f.note_lease(Some("n3"), 13);
    assert_eq!(f.begin_candidate(12), Err(ReplError::Fenced), "a late grant does not undo an epoch a read showed");
}
