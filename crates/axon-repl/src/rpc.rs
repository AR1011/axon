use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axon::{Actor, ActorHandle, Context};
use axon_cluster::{ActorProtocol, CallError, Cluster, ClusterError, Rejection, RemoteRef, Reply, WireProtocol};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::config::ReplError;
use crate::wire::{PeerResponse, REPL_PROTOCOL, REPL_SCHEMA, decode_response};

pub fn peer_endpoint_name(group: &str) -> String {
    format!("axon-repl/{group}/peer")
}

/// Name under which the active primary publishes its epoch-fenced locator via [`Cluster::publish_epoch`].
pub fn primary_endpoint_name(group: &str) -> String {
    format!("axon-repl/{group}/primary")
}

pub fn lease_key(group: &str) -> String {
    format!("axon-repl/{group}")
}

/// Primary status response returned by the epoch-published primary locator actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrimaryStatus {
    pub node_id: u32,
    pub epoch: u64,
    pub commit_index: u64,
}

impl fmt::Display for PrimaryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node={} epoch={} commit={}", self.node_id, self.epoch, self.commit_index)
    }
}

/// Lightweight protocol published by the active primary via [`Cluster::publish_epoch`] so cluster
/// callers deterministically resolve the highest-epoch primary during failover overlaps.
#[derive(Clone, Copy, Debug, Default)]
pub struct PrimaryProtocol;

pub struct PrimaryQueryMsg {
    pub reply: Option<Reply<PrimaryStatus>>,
}

impl WireProtocol for PrimaryProtocol {
    const ID: u64 = 0x4158_4f4e_5250_5249;
    const SCHEMA: u16 = 1;
    const NAME: &'static str = "axon-repl-primary";

    type Message = ();
    type Reply = PrimaryStatus;

    fn encode(_message: ()) -> Result<Bytes, CallError> {
        Ok(Bytes::new())
    }

    fn decode_reply(mut body: Bytes) -> Result<Self::Reply, CallError> {
        if body.remaining() != 20 {
            return Err(CallError::Codec("invalid primary status reply".into()));
        }
        Ok(PrimaryStatus { node_id: body.get_u32_le(), epoch: body.get_u64_le(), commit_index: body.get_u64_le() })
    }
}

impl ActorProtocol for PrimaryProtocol {
    type Mailbox = PrimaryQueryMsg;

    fn encode_reply(reply: Self::Reply) -> Result<Bytes, CallError> {
        let mut out = BytesMut::with_capacity(20);
        out.put_u32_le(reply.node_id);
        out.put_u64_le(reply.epoch);
        out.put_u64_le(reply.commit_index);
        Ok(out.freeze())
    }

    fn decode(_body: Bytes, reply: Option<Reply<Self::Reply>>) -> Result<Self::Mailbox, Rejection> {
        Ok(PrimaryQueryMsg { reply })
    }
}

struct PrimaryLocatorActor {
    node_id: u32,
    epoch: u64,
    commit_index: Arc<AtomicU64>,
}

impl Actor for PrimaryLocatorActor {
    type Message = PrimaryQueryMsg;
    type Error = Infallible;

    fn on_message(&mut self, msg: Self::Message, _cx: &mut Context<'_, Self>) -> Result<(), Self::Error> {
        if let Some(reply) = msg.reply {
            let _ = reply.send(PrimaryStatus {
                node_id: self.node_id,
                epoch: self.epoch,
                commit_index: self.commit_index.load(Ordering::Acquire),
            });
        }
        Ok(())
    }
}

pub struct PrimaryPublication {
    cluster: Cluster,
    handle: ActorHandle<PrimaryQueryMsg>,
    remote: RemoteRef<PrimaryProtocol>,
}

impl PrimaryPublication {
    pub fn publish(
        cluster: &Cluster,
        group: &str,
        node_id: u32,
        epoch: u64,
        commit_index: Arc<AtomicU64>,
    ) -> Result<Option<Self>, ReplError> {
        let Some(system) = cluster.system() else {
            return Ok(None);
        };
        let handle = system
            .spawn(PrimaryLocatorActor { node_id, epoch, commit_index })
            .start()
            .map_err(|e| ReplError::Cluster(format!("spawn primary locator: {e}")))?;
        let name = primary_endpoint_name(group);
        let remote = cluster
            .publish_epoch::<PrimaryProtocol>(&handle, &name, epoch)
            .map_err(|e| ReplError::Cluster(format!("publish_epoch {name}: {e}")))?;
        Ok(Some(Self { cluster: cluster.clone(), handle, remote }))
    }

    pub fn unpublish(self) {
        self.cluster.unpublish(&self.remote);
        self.handle.lifecycle.stop();
    }
}

/// Sends a pre-encoded peer request body to `peer_name` using a precomputed `endpoint` name.
pub async fn send_raw_peer_request(
    cluster: &Cluster,
    peer_name: &str,
    endpoint: &str,
    body: Bytes,
    timeout: Duration,
) -> Result<PeerResponse, ClusterError> {
    let raw = tokio::time::timeout(timeout, cluster.request(peer_name, endpoint, REPL_PROTOCOL, REPL_SCHEMA, body))
        .await
        .map_err(|_| ClusterError::Call(CallError::Timeout))??;
    decode_response(raw).ok_or_else(|| ClusterError::Call(CallError::Codec("invalid repl peer response".into())))
}

/// Raw wire protocol for peer-to-peer replication RPCs, enabling cached `RemoteRef` fast-path calls.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PeerWireProtocol;

impl WireProtocol for PeerWireProtocol {
    const ID: u64 = REPL_PROTOCOL;
    const SCHEMA: u16 = REPL_SCHEMA;
    const NAME: &'static str = "axon-repl-peer";

    type Message = Bytes;
    type Reply = Bytes;

    #[inline]
    fn encode(message: Bytes) -> Result<Bytes, CallError> {
        Ok(message)
    }

    #[inline]
    fn decode_reply(body: Bytes) -> Result<Bytes, CallError> {
        Ok(body)
    }
}

/// Sends a pre-encoded peer request using a cached `RemoteRef` when available, resolving and returning a fresh
/// handle on cache miss. Uses `request_within` directly so no extra `tokio::time::timeout` timer is allocated.
pub(crate) async fn send_peer_request_cached(
    cluster: &Cluster,
    peer_name: &str,
    endpoint: &str,
    cached: Option<RemoteRef<PeerWireProtocol>>,
    body: Bytes,
    timeout: Duration,
) -> (Option<RemoteRef<PeerWireProtocol>>, Result<PeerResponse, ClusterError>) {
    let (remote, freshly_resolved) = match cached {
        Some(r) => (r, false),
        None => {
            match tokio::time::timeout(timeout, cluster.resolve_on::<PeerWireProtocol>(peer_name, endpoint)).await {
                Ok(Ok(r)) => (r, true),
                Ok(Err(e)) => return (None, Err(e)),
                Err(_) => return (None, Err(ClusterError::Call(CallError::Timeout))),
            }
        }
    };
    match remote.request_within(body, timeout).await {
        Ok(raw) => {
            let decoded = decode_response(raw)
                .ok_or_else(|| ClusterError::Call(CallError::Codec("invalid repl peer response".into())));
            (freshly_resolved.then_some(remote), decoded)
        }
        Err(err) => (None, Err(ClusterError::Call(err))),
    }
}
