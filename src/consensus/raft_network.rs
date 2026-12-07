use std::collections::HashMap;
use std::future::Future;
use std::io::SeekFrom;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use openraft::AnyError;
use openraft::base::{BoxFuture, BoxStream};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::consensus::Command;
use crate::consensus::raft_types::{
    ForwardRequest, ForwardResponse, RetcdNode, RetcdSnapshot, RetcdVote, TypeConfig, bin_codec,
    decode_forward_resp, encode_forward_propose_ref, encode_forward_req, encode_raw_range_req,
    encode_read_index_req,
};
use crate::error::{Result, RetcdError};
use crate::proto::etcdserverpb::{RangeRequest, RangeResponse};
use crate::proto::raftpb::{RaftPayload, SnapshotChunk, peer_raft_client::PeerRaftClient};

const SNAPSHOT_CHUNK_BYTES: usize = 64 * 1024;
pub const PEER_MAX_MSG_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
pub struct PeerChannelPool {
    clients: RwLock<HashMap<String, PeerRaftClient<Channel>>>,
    connect_lock: tokio::sync::Mutex<()>,
    tls: Option<ClientTlsConfig>,
}

impl PeerChannelPool {
    pub fn new(tls: Option<ClientTlsConfig>) -> Self {
        Self { clients: RwLock::new(HashMap::new()), connect_lock: tokio::sync::Mutex::new(()), tls }
    }

    pub async fn get(&self, url: &str) -> Result<PeerRaftClient<Channel>> {
        if let Some(c) = self.clients.read().get(url) { return Ok(c.clone()); }
        // Singleflight connection establishment prevents 200-way SYN flood thundering herd (Bug #11)!
        let _guard = self.connect_lock.lock().await;
        if let Some(c) = self.clients.read().get(url) { return Ok(c.clone()); }
        let c = connect_peer(url, Duration::from_secs(3), self.tls.clone()).await.map_err(RetcdError::Internal)?;
        self.clients.write().insert(url.to_string(), c.clone());
        Ok(c)
    }

    pub async fn forward(&self, url: &str, req: &ForwardRequest) -> Result<ForwardResponse> {
        let data = encode_forward_req(req).map_err(RetcdError::Internal)?;
        self.forward_raw(url, data).await
    }

    /// Zero-clone `Command` propose forwarding (eliminates deep clone of `Command::Batch`!).
    pub async fn forward_propose(&self, url: &str, cmd: &Command) -> Result<crate::consensus::ApplyResult> {
        let data = encode_forward_propose_ref(cmd).map_err(RetcdError::Internal)?;
        match self.forward_raw(url, data).await? {
            ForwardResponse::Propose(r) => Ok(r),
            _ => Err(RetcdError::Internal("bad forward propose".into())),
        }
    }

    /// Zero-clone raw-prost `Range` forward fast path.
    pub async fn forward_range(&self, url: &str, req: &RangeRequest) -> Result<RangeResponse> {
        let data = encode_raw_range_req(req).map_err(RetcdError::Internal)?;
        match self.forward_raw(url, data).await? {
            ForwardResponse::Range(r) => Ok(r),
            _ => Err(RetcdError::Internal("bad forward range".into())),
        }
    }

    /// 1-byte request / 17-byte response `(term, index)` ReadIndex barrier RPC for linearizable Follower local reads.
    pub async fn forward_read_index(&self, url: &str) -> Result<(u64, u64)> {
        match self.forward_raw(url, encode_read_index_req()).await? {
            ForwardResponse::ReadIndex { term, index } => Ok((term, index)),
            _ => Err(RetcdError::Internal("bad forward read_index".into())),
        }
    }

    async fn forward_raw(&self, url: &str, data: Vec<u8>) -> Result<ForwardResponse> {
        let mut c = self.get(url).await?;
        let resp = match c.forward(RaftPayload { data: Bytes::from(data) }).await {
            Ok(r) => r.into_inner(),
            Err(s) => {
                if matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::DeadlineExceeded) {
                    self.clients.write().remove(url);
                }
                return Err(RetcdError::Internal(format!("forward rpc: {s}")));
            }
        };
        decode_forward_resp(&resp.data).map_err(RetcdError::Internal)?
    }
}

async fn connect_peer(url: &str, timeout: Duration, tls: Option<ClientTlsConfig>) -> std::result::Result<PeerRaftClient<Channel>, String> {
    let mut ep = Endpoint::from_shared(url.to_string()).map_err(|e| format!("bad peer {url}: {e}"))?
        .connect_timeout(timeout.min(Duration::from_secs(3)))
        .tcp_nodelay(true)
        .http2_adaptive_window(true)
        .initial_connection_window_size(Some(4 * 1024 * 1024))
        .initial_stream_window_size(Some(2 * 1024 * 1024))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_timeout(Duration::from_secs(20));
    if let Some(tls_cfg) = tls {
        ep = ep.tls_config(tls_cfg).map_err(|e| format!("peer tls {url}: {e}"))?;
    }
    let ch = ep.connect().await.map_err(|e| format!("connect {url}: {e}"))?;
    Ok(PeerRaftClient::new(ch).max_decoding_message_size(PEER_MAX_MSG_BYTES).max_encoding_message_size(PEER_MAX_MSG_BYTES))
}

#[derive(Clone, Default)]
pub struct GrpcRaftNetworkFactory {
    pub tls: Option<ClientTlsConfig>,
}

impl RaftNetworkFactory<TypeConfig> for GrpcRaftNetworkFactory {
    type Network = GrpcRaftNetwork;
    async fn new_client(&mut self, _: u64, node: &RetcdNode) -> Self::Network {
        GrpcRaftNetwork {
            url: node.primary_peer_url().unwrap_or_default().to_string(),
            tls: self.tls.clone(),
            client: None,
        }
    }
}

pub struct GrpcRaftNetwork {
    url: String,
    tls: Option<ClientTlsConfig>,
    client: Option<PeerRaftClient<Channel>>,
}

fn unreach(msg: impl ToString) -> Unreachable<TypeConfig> {
    Unreachable::new(&AnyError::error(msg.to_string()))
}

impl GrpcRaftNetwork {
    async fn client(&mut self, timeout: Duration) -> std::result::Result<PeerRaftClient<Channel>, Unreachable<TypeConfig>> {
        if self.client.is_none() {
            self.client = Some(connect_peer(&self.url, timeout, self.tls.clone()).await.map_err(unreach)?);
        }
        Ok(self.client.as_ref().unwrap().clone())
    }

    async fn unary<Req: Serialize, Resp: DeserializeOwned, F, Fut>(
        &mut self, rpc: &Req, opt: RPCOption, call: F,
    ) -> std::result::Result<Resp, RPCError<TypeConfig>>
    where
        F: FnOnce(PeerRaftClient<Channel>, tonic::Request<RaftPayload>) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<RaftPayload>, tonic::Status>>,
    {
        let data = bin_codec::encode(rpc).map_err(|e| RPCError::Unreachable(unreach(e)))?;
        let client = self.client(opt.soft_ttl()).await.map_err(RPCError::Unreachable)?;
        let mut req = tonic::Request::new(RaftPayload { data: Bytes::from(data) });
        req.set_timeout(opt.soft_ttl());
        let resp = match call(client, req).await {
            Ok(r) => r.into_inner(),
            Err(s) => { self.client = None; return Err(RPCError::Unreachable(unreach(s))); }
        };
        bin_codec::decode(&resp.data).map_err(|e| RPCError::Unreachable(unreach(e)))
    }
}

impl RaftNetworkV2<TypeConfig> for GrpcRaftNetwork {
    type SnapshotData = tokio::fs::File;

    async fn append_entries(&mut self, rpc: AppendEntriesRequest<TypeConfig>, opt: RPCOption) -> std::result::Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let wire: StreamAppendResult<TypeConfig> = self.unary(&rpc, opt, |mut c, r| async move { c.append_entries(r).await }).await?;
        Ok(wire.map_err(Into::into))
    }

    /// Native gRPC bidirectional streaming `AppendEntries` for pipelined Raft log replication
    /// (eliminates per-RPC HTTP/2 stream setup & HPACK header overhead on Leader -> Follower replication).
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        opt: RPCOption,
    ) -> BoxFuture<'s, std::result::Result<BoxStream<'s, std::result::Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>, RPCError<TypeConfig>>>
    where
        S: Stream<Item = AppendEntriesRequest<TypeConfig>> + Send + Unpin + 'static,
    {
        Box::pin(async move {
            let mut client = self.client(opt.soft_ttl()).await.map_err(RPCError::Unreachable)?;
            let req_stream = input.filter_map(|req| async move {
                bin_codec::encode(&req).ok().map(|data| RaftPayload { data: Bytes::from(data) })
            });
            let resp_stream = match client.stream_append(tonic::Request::new(req_stream)).await {
                Ok(r) => r.into_inner(),
                Err(s) => {
                    self.client = None;
                    return Err(RPCError::Unreachable(unreach(s)));
                }
            };
            let mapped = resp_stream.map(|item| {
                let payload = item.map_err(|s| RPCError::Unreachable(unreach(s)))?;
                let wire: StreamAppendResult<TypeConfig> = bin_codec::decode(&payload.data)
                    .map_err(|e| RPCError::Unreachable(unreach(e)))?;
                Ok(wire.map_err(Into::into))
            });
            let boxed: BoxStream<'s, std::result::Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>> = Box::pin(mapped);
            Ok(boxed)
        })
    }

    async fn vote(&mut self, rpc: VoteRequest<TypeConfig>, opt: RPCOption) -> std::result::Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.unary(&rpc, opt, |mut c, r| async move { c.vote(r).await }).await
    }
    async fn pre_vote(&mut self, rpc: VoteRequest<TypeConfig>, opt: RPCOption) -> std::result::Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.unary(&rpc, opt, |mut c, r| async move { c.pre_vote(r).await }).await
    }
    async fn transfer_leader(&mut self, rpc: TransferLeaderRequest<TypeConfig>, opt: RPCOption) -> std::result::Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.unary(&rpc, opt, |mut c, r| async move { c.transfer_leader(r).await }).await
    }

    async fn full_snapshot(
        &mut self,
        vote: RetcdVote,
        mut snapshot: RetcdSnapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        opt: RPCOption,
    ) -> std::result::Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let vote_bin = bin_codec::encode(&vote).map_err(|e| StreamingError::Unreachable(unreach(e)))?;
        let meta_bin = bin_codec::encode(&snapshot.meta).map_err(|e| StreamingError::Unreachable(unreach(e)))?;
        let timeout = opt.soft_ttl().max(Duration::from_secs(30));
        let mut client = self.client(timeout).await.map_err(StreamingError::Unreachable)?;
        snapshot.snapshot.seek(SeekFrom::Start(0)).await.map_err(|e| StreamingError::Unreachable(unreach(e)))?;

        let (tx, rx) = mpsc::channel::<SnapshotChunk>(8);
        let mut file = snapshot.snapshot;
        let sender = tokio::spawn(async move {
            let mut cancel = std::pin::pin!(cancel);
            let mut buf = vec![0u8; SNAPSHOT_CHUNK_BYTES];
            let mut first = true;
            loop {
                let n = file.read(&mut buf).await.unwrap_or(0);
                if n == 0 && !first { break; }
                let chunk = SnapshotChunk {
                    vote_json: if first { Bytes::from(vote_bin.clone()) } else { Bytes::new() },
                    meta_json: if first { Bytes::from(meta_bin.clone()) } else { Bytes::new() },
                    data: Bytes::copy_from_slice(&buf[..n]),
                };
                first = false;
                tokio::select! {
                    closed = &mut cancel => return Err(closed),
                    res = tx.send(chunk) => if res.is_err() { break; },
                }
                if n == 0 { break; }
            }
            Ok::<(), ReplicationClosed>(())
        });

        let mut req = tonic::Request::new(ReceiverStream::new(rx));
        req.set_timeout(timeout);
        let rpc_res = client.install_full_snapshot(req).await;
        if let Ok(Err(closed)) = sender.await {
            self.client = None;
            return Err(StreamingError::Closed(closed));
        }
        let resp = match rpc_res {
            Ok(r) => r.into_inner(),
            Err(s) => { self.client = None; return Err(StreamingError::Unreachable(unreach(s))); }
        };
        bin_codec::decode(&resp.data).map_err(|e| StreamingError::Unreachable(unreach(e)))
    }
}
