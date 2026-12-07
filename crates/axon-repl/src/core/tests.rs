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
    // Leader at epoch 4 probes at prev_seq=3, prev_epoch=3 -> conflict at epoch 2 starting at seq 2.
    let res = follower.handle_append(AppendReq {
        epoch: 4,
        primary_id: 1,
        primary_incarnation: 1,
        prev_seq: 3,
        prev_epoch: 3,
        leader_commit: 1,
        entries: vec![],
    });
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
    let res2 = follower.handle_append(AppendReq {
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
    });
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
        &PreVoteReq { candidate_id: 3, candidate_incarnation: 1, epoch_hint: 6, last_log_epoch: 4, last_log_seq: 10 },
        true,
    );
    assert!(!pv.granted);

    // Formal vote also rejects stale log (5, 1) < (5, 2) even at higher epoch 6, while advancing voter's fence epoch!
    let vr = voter.handle_vote(&VoteReq {
        epoch: 6,
        candidate_id: 3,
        candidate_incarnation: 1,
        last_log_epoch: 5,
        last_log_seq: 1,
    });
    assert!(!vr.resp.granted);
    assert_eq!(vr.resp.epoch, 6);
    assert_eq!(vr.write_meta.unwrap().current_epoch, 6);
    assert_eq!(voter.hard_state().voted_for, None);

    // Up-to-date candidate (5, 2) wins the vote for epoch 6.
    let vr2 = voter.handle_vote(&VoteReq {
        epoch: 6,
        candidate_id: 1,
        candidate_incarnation: 1,
        last_log_epoch: 5,
        last_log_seq: 2,
    });
    assert!(vr2.resp.granted);
    assert_eq!(vr2.write_meta.unwrap().voted_for, Some(1));

    // Another candidate for the same epoch 6 is denied (one vote per epoch).
    let vr3 = voter.handle_vote(&VoteReq {
        epoch: 6,
        candidate_id: 3,
        candidate_incarnation: 1,
        last_log_epoch: 5,
        last_log_seq: 5,
    });
    assert!(!vr3.resp.granted);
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
    let res = follower.handle_append(AppendReq {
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
    });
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
