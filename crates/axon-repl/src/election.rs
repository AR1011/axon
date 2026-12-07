use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use crate::storage::WalSyncFuture;
use axon_cluster::{Cluster, LeaseCasOutcome, LeaseClient, LeaseGuard, LeaseOptions, OwnershipError};

use crate::config::{ReplError, VoterConfig};
use crate::rpc::{lease_key, send_peer_request};
use crate::wire::{PeerRequest, PeerResponse, PreVoteReq, VoteReq, decode_voter_config, encode_voter_config};

pub(crate) enum Stage1Outcome {
    LeaseAcquired { guard: LeaseGuard, voters: VoterConfig },
    Held { holder: Option<String> },
    HigherEpoch(u64),
    NotVoter(VoterConfig),
    Failed,
}

pub(crate) struct Stage1Params {
    pub cluster: Cluster,
    pub leases: LeaseClient,
    pub group: String,
    pub node_id: u32,
    pub incarnation: u64,
    pub voters: VoterConfig,
    pub epoch_hint: u64,
    pub last_log_epoch: u64,
    pub last_log_seq: u64,
    pub rpc_timeout: Duration,
    pub grace: Duration,
    pub liveness: Arc<AtomicU64>,
    pub directed: bool,
}

pub(crate) async fn run_stage1(p: Stage1Params) -> Stage1Outcome {
    // Stage 1a: Pre-Vote across voters (skipped on 1-node group or directed switchover).
    if !p.directed && p.voters.voters.len() > 1 {
        let req = PeerRequest::PreVote(PreVoteReq {
            candidate_id: p.node_id,
            candidate_incarnation: p.incarnation,
            epoch_hint: p.epoch_hint,
            last_log_epoch: p.last_log_epoch,
            last_log_seq: p.last_log_seq,
        });
        let mut futs = Vec::new();
        for v in &p.voters.voters {
            if v.node_id == p.node_id {
                continue;
            }
            let c = p.cluster.clone();
            let name = v.node_name.clone();
            let g = p.group.clone();
            let r = req.clone();
            let timeout = p.rpc_timeout;
            futs.push(tokio::spawn(async move { send_peer_request(&c, &name, &g, &r, timeout).await }));
        }
        let mut grants = 1usize;
        let mut highest_seen = 0u64;
        for fut in futs {
            if let Ok(Ok(PeerResponse::PreVote(resp))) = fut.await {
                highest_seen = highest_seen.max(resp.current_epoch);
                if resp.granted {
                    grants += 1;
                }
            }
        }
        if highest_seen > p.epoch_hint {
            return Stage1Outcome::HigherEpoch(highest_seen);
        }
        if grants < p.voters.majority() {
            return Stage1Outcome::Failed;
        }
    }

    // Stage 1b: Acquire lease with liveness gate and inspect/bootstrap committed VoterConfig.
    let lkey = lease_key(&p.group);
    let opts = LeaseOptions::new().with_liveness(p.liveness, p.grace);
    match p.leases.acquire_with_value_opts(&lkey, opts).await {
        Ok((guard, existing_val)) => {
            let authoritative = match existing_val.and_then(decode_voter_config) {
                Some(vc) => vc,
                None => {
                    let seed = VoterConfig::normalized(1, p.voters.voters.clone());
                    let encoded = encode_voter_config(&seed);
                    match guard.compare_and_set_value(None, Some(encoded)).await {
                        Ok(LeaseCasOutcome::Updated { .. }) => seed,
                        Ok(LeaseCasOutcome::Mismatch(snap)) => snap.value.and_then(decode_voter_config).unwrap_or(seed),
                        Err(_) => {
                            let _ = guard.release().await;
                            return Stage1Outcome::Failed;
                        }
                    }
                }
            };
            if !authoritative.contains(p.node_id) {
                let _ = guard.release().await;
                return Stage1Outcome::NotVoter(authoritative);
            }
            Stage1Outcome::LeaseAcquired { guard, voters: authoritative }
        }
        Err(OwnershipError::Held(holder)) => Stage1Outcome::Held { holder },
        Err(_) => Stage1Outcome::Failed,
    }
}

pub(crate) struct Stage2Params {
    pub cluster: Cluster,
    pub group: String,
    pub epoch: u64,
    pub node_id: u32,
    pub incarnation: u64,
    pub voters: VoterConfig,
    pub last_log_epoch: u64,
    pub last_log_seq: u64,
    pub rpc_timeout: Duration,
    pub wal_sync: Result<WalSyncFuture, ReplError>,
}

pub(crate) async fn run_stage2(p: Stage2Params) -> (bool, u64) {
    // Persist hard state durably before soliciting formal votes.
    match p.wal_sync {
        Ok(sync) => {
            if sync.wait_durable().await.is_err() {
                return (false, p.epoch);
            }
        }
        Err(_) => return (false, p.epoch),
    }

    if p.voters.voters.len() <= 1 {
        return (true, p.epoch);
    }

    let req = PeerRequest::Vote(VoteReq {
        epoch: p.epoch,
        candidate_id: p.node_id,
        candidate_incarnation: p.incarnation,
        last_log_epoch: p.last_log_epoch,
        last_log_seq: p.last_log_seq,
    });
    let mut futs = Vec::new();
    for v in &p.voters.voters {
        if v.node_id == p.node_id {
            continue;
        }
        let c = p.cluster.clone();
        let name = v.node_name.clone();
        let g = p.group.clone();
        let r = req.clone();
        let timeout = p.rpc_timeout;
        futs.push(tokio::spawn(async move { send_peer_request(&c, &name, &g, &r, timeout).await }));
    }
    let mut grants = 1usize;
    let mut max_epoch = p.epoch;
    for fut in futs {
        if let Ok(Ok(PeerResponse::Vote(resp))) = fut.await {
            max_epoch = max_epoch.max(resp.epoch);
            if resp.granted && resp.epoch == p.epoch {
                grants += 1;
            }
        }
    }
    let won = max_epoch == p.epoch && grants >= p.voters.majority();
    (won, max_epoch)
}
