use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::Poll;
use std::time::Duration;

use axon_cluster::{Cluster, ClusterError, LeaseCasOutcome, LeaseClient, LeaseGuard, LeaseOptions, OwnershipError};

use crate::config::{ReplError, VoterConfig};
use crate::rpc::{lease_key, peer_endpoint_name, send_raw_peer_request};
use crate::storage::WalSyncFuture;
use crate::wire::{
    PeerRequest, PeerResponse, PreVoteReq, VoteReq, decode_voter_config, encode_request, encode_voter_config,
};

type PeerRpcFuture<'a> = Pin<Box<dyn Future<Output = Result<PeerResponse, ClusterError>> + Send + 'a>>;

async fn next_completed<'a>(futs: &mut Vec<PeerRpcFuture<'a>>) -> Option<Result<PeerResponse, ClusterError>> {
    if futs.is_empty() {
        return None;
    }
    std::future::poll_fn(|cx| {
        for i in 0..futs.len() {
            if let Poll::Ready(res) = futs[i].as_mut().poll(cx) {
                drop(futs.swap_remove(i));
                return Poll::Ready(Some(res));
            }
        }
        Poll::Pending
    })
    .await
}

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
        let endpoint = peer_endpoint_name(&p.group);
        let body = encode_request(&req);
        let majority = p.voters.majority();
        let mut futs: Vec<PeerRpcFuture<'_>> = Vec::with_capacity(p.voters.voters.len().saturating_sub(1));
        for v in &p.voters.voters {
            if v.node_id == p.node_id {
                continue;
            }
            let c = &p.cluster;
            let name = v.node_name.as_str();
            let ep = endpoint.as_str();
            let b = body.clone();
            let timeout = p.rpc_timeout;
            futs.push(Box::pin(async move { send_raw_peer_request(c, name, ep, b, timeout).await }));
        }
        let mut grants = 1usize;
        let mut highest_seen = 0u64;
        while let Some(res) = next_completed(&mut futs).await {
            if let Ok(PeerResponse::PreVote(resp)) = res {
                highest_seen = highest_seen.max(resp.current_epoch);
                if highest_seen > p.epoch_hint {
                    return Stage1Outcome::HigherEpoch(highest_seen);
                }
                if resp.granted {
                    grants += 1;
                    if grants >= majority {
                        break;
                    }
                }
            }
            if grants + futs.len() < majority {
                return Stage1Outcome::Failed;
            }
        }
        if highest_seen > p.epoch_hint {
            return Stage1Outcome::HigherEpoch(highest_seen);
        }
        if grants < majority {
            return Stage1Outcome::Failed;
        }
    }

    // Stage 1b: Acquire lease with liveness gate and inspect/bootstrap committed VoterConfig.
    let lkey = lease_key(&p.group);
    let opts = LeaseOptions::new().with_liveness(p.liveness, p.grace);
    match p.leases.acquire_with_value_opts(&lkey, opts).await {
        Ok((guard, existing_val)) => {
            // The voters are written again under this epoch, before any vote: a replica that reads the lease while
            // no holder shows in it still sees the epoch, as the one the value was last written under.
            let (expected, authoritative) = match existing_val.clone().and_then(decode_voter_config) {
                Some(vc) => (existing_val, vc),
                None => (None, VoterConfig::normalized(1, p.voters.voters.clone())),
            };
            let authoritative = if !authoritative.contains(p.node_id) {
                authoritative
            } else {
                let value = expected.clone().unwrap_or_else(|| encode_voter_config(&authoritative));
                match guard.compare_and_set_value(expected, Some(value)).await {
                    Ok(LeaseCasOutcome::Updated { .. }) => authoritative,
                    Ok(LeaseCasOutcome::Mismatch(snap)) => {
                        snap.value.and_then(decode_voter_config).unwrap_or(authoritative)
                    }
                    Err(_) => {
                        let _ = guard.release().await;
                        return Stage1Outcome::Failed;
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
    let endpoint = peer_endpoint_name(&p.group);
    let body = encode_request(&req);
    let majority = p.voters.majority();
    let mut futs: Vec<PeerRpcFuture<'_>> = Vec::with_capacity(p.voters.voters.len().saturating_sub(1));
    for v in &p.voters.voters {
        if v.node_id == p.node_id {
            continue;
        }
        let c = &p.cluster;
        let name = v.node_name.as_str();
        let ep = endpoint.as_str();
        let b = body.clone();
        let timeout = p.rpc_timeout;
        futs.push(Box::pin(async move { send_raw_peer_request(c, name, ep, b, timeout).await }));
    }
    let mut grants = 1usize;
    let mut max_epoch = p.epoch;
    while let Some(res) = next_completed(&mut futs).await {
        if let Ok(PeerResponse::Vote(resp)) = res {
            max_epoch = max_epoch.max(resp.epoch);
            if max_epoch > p.epoch {
                return (false, max_epoch);
            }
            if resp.granted && resp.epoch == p.epoch {
                grants += 1;
                if grants >= majority {
                    return (true, max_epoch);
                }
            }
        }
        if grants + futs.len() < majority {
            return (false, max_epoch);
        }
    }
    let won = max_epoch == p.epoch && grants >= majority;
    (won, max_epoch)
}
