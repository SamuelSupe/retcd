use std::collections::{BTreeMap, BTreeSet};
use std::io::SeekFrom;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_core::Stream;
use openraft::ChangeMembers;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::{ClientWriteError, LinearizableReadError, RaftError};
use openraft::raft::{
    AppendEntriesRequest, ReadPolicy, StreamAppendResult, TransferLeaderRequest, VoteRequest,
};
use openraft::{Config as RaftConfig, Raft, SnapshotPolicy};
use rand::RngExt;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch as tokio_watch};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

use crate::config::{LinearizableReadMode, ServerConfig};
use crate::consensus::raft_log::SegmentedRaftWal;
use crate::consensus::raft_network::{GrpcRaftNetworkFactory, PEER_MAX_MSG_BYTES, PeerChannelPool};
use crate::consensus::raft_sm::OpenRaftStateMachine;
use crate::consensus::raft_types::{
    ClusterAdminRequest, ClusterAdminResponse, ForwardRequest, ForwardResponse, RaftResponse,
    RetcdNode, RetcdSnapshot, RetcdSnapshotMeta, RetcdVote, TypeConfig, bin_codec,
    decode_forward_req, encode_forward_resp,
};
use crate::consensus::{ApplyResult, ClusterStatus, Command, ConsensusEngine, RetcdStateMachine};
use crate::error::{Result, RetcdError};
use crate::proto::etcdserverpb::{
    LeaseLeasesResponse, LeaseTimeToLiveResponse, Member, RangeRequest, RangeResponse,
    ResponseHeader,
};
use crate::proto::raftpb::{
    RaftPayload, SnapshotChunk,
    peer_raft_server::{PeerRaft, PeerRaftServer},
};

const MAX_FWD_RETRIES: usize = 5;
const PROPOSE_PIPELINE_DEPTH: usize = 4;
pub type RetcdRaft = Raft<TypeConfig, OpenRaftStateMachine>;

type ProposeItem = (Command, oneshot::Sender<Result<ApplyResult>>);
type ReadBarrierItem = oneshot::Sender<Result<(u64, u64)>>;

pub struct OpenRaftEngine {
    node_id: u64,
    raft: RetcdRaft,
    log_store: SegmentedRaftWal,
    state_machine: Arc<RetcdStateMachine>,
    peer_pool: PeerChannelPool,
    peer_addr: SocketAddr,
    read_policy: ReadPolicy,
    incoming_snap_seq: AtomicU64,
    admin_lock: Mutex<()>,
    propose_tx: mpsc::Sender<ProposeItem>,
    read_barrier_tx: mpsc::Sender<ReadBarrierItem>,
    peer_shutdown_tx: tokio_watch::Sender<bool>,
    bg_handles: Mutex<Vec<JoinHandle<()>>>,
}

impl OpenRaftEngine {
    pub async fn start(
        config: &ServerConfig,
        state_machine: Arc<RetcdStateMachine>,
        peer_listen_addr: SocketAddr,
        initial_members: BTreeMap<u64, RetcdNode>,
        local_client_urls: Vec<String>,
    ) -> Result<Arc<Self>> {
        let node_id = state_machine.meta().member_id;
        let log_store = SegmentedRaftWal::open_with_options(
            &config.data_dir,
            config.raft_wal_cache_max_bytes,
            Some(state_machine.metrics().clone()),
        )?;
        let raft_sm = OpenRaftStateMachine::new(state_machine.clone(), config.min_restart_grace_ttl_secs)?;
        let peer_client_tls = config.peer_client_tls()?;
        let peer_server_tls = config.peer_server_tls()?;

        let raft_cfg = Arc::new(
            RaftConfig {
                cluster_name: format!("retcd-{}", state_machine.meta().cluster_id),
                heartbeat_interval: config.raft_heartbeat_interval_ms,
                election_timeout_min: config.raft_election_timeout_min_ms,
                election_timeout_max: config.raft_election_timeout_max_ms,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(config.raft_snapshot_logs_since_last),
                max_in_snapshot_log_to_keep: config.raft_max_in_snapshot_log_to_keep,
                enable_pre_vote: Some(true),
                ..Default::default()
            }
            .validate()
            .map_err(|e| RetcdError::InvalidArgument(format!("invalid raft config: {e}")))?,
        );

        let raft = Raft::build(
            node_id,
            raft_cfg,
            GrpcRaftNetworkFactory { tls: peer_client_tls.clone() },
            log_store.clone(),
            raft_sm,
        )
        .await
        .map_err(|e| RetcdError::Internal(format!("openraft build: {e}")))?;

        let listener = TcpListener::bind(peer_listen_addr).await?;
        let bound_peer_addr = listener.local_addr()?;
        let (peer_shutdown_tx, mut peer_shutdown_rx) = tokio_watch::channel(false);
        let read_policy = match config.linearizable_read_mode {
            LinearizableReadMode::Lease => ReadPolicy::LeaseRead,
            LinearizableReadMode::ReadIndex => ReadPolicy::ReadIndex,
        };
        let (propose_tx, propose_rx) = mpsc::channel::<ProposeItem>(4096);
        let (read_barrier_tx, read_barrier_rx) = mpsc::channel::<ReadBarrierItem>(4096);

        let engine = Arc::new(Self {
            node_id,
            raft: raft.clone(),
            log_store,
            state_machine,
            peer_pool: PeerChannelPool::new(peer_client_tls),
            peer_addr: bound_peer_addr,
            read_policy,
            incoming_snap_seq: AtomicU64::new(1),
            admin_lock: Mutex::new(()),
            propose_tx,
            read_barrier_tx,
            peer_shutdown_tx,
            bg_handles: Mutex::new(Vec::new()),
        });

        let peer_svc = PeerRaftServer::new(PeerRaftService { engine: engine.clone() })
            .max_decoding_message_size(PEER_MAX_MSG_BYTES)
            .max_encoding_message_size(PEER_MAX_MSG_BYTES);

        let mut builder = Server::builder()
            .tcp_nodelay(true)
            .http2_adaptive_window(Some(true))
            .max_concurrent_streams(Some(4096))
            .http2_keepalive_interval(Some(Duration::from_secs(10)))
            .http2_keepalive_timeout(Some(Duration::from_secs(20)));
        if let Some(tls) = peer_server_tls {
            builder = builder.tls_config(tls).map_err(|e| RetcdError::InvalidArgument(format!("peer server tls: {e}")))?;
        }

        let peer_srv_handle = tokio::spawn(async move {
            let _ = builder
                .add_service(peer_svc)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    while !*peer_shutdown_rx.borrow() {
                        if peer_shutdown_rx.changed().await.is_err() { break; }
                    }
                })
                .await;
        });

        // Zero-delay adaptive pipelined `Command::Batch` coalescer (1 req = 0us delay; N concurrent = 1 Raft entry!).
        let propose_handle = spawn_propose_coalescer(engine.clone(), propose_rx, config.max_batch_size.max(1));
        // Strictly linearizable ping-pong `ReadIndex` barrier coalescer (N concurrent reads = 1 barrier!).
        let read_handle = spawn_read_barrier_coalescer(engine.clone(), read_barrier_rx);
        *engine.bg_handles.lock().await = vec![peer_srv_handle, propose_handle, read_handle];

        raft.run();

        if !initial_members.is_empty() {
            let is_lowest = initial_members.keys().next().copied() == Some(node_id);
            if is_lowest {
                if !raft.is_initialized().await.unwrap_or(true)
                    && let Err(err) = raft.initialize(initial_members.clone()).await
                {
                    warn!(node_id, error = %err, "Raft initialize skipped");
                }
            } else {
                let (r_boot, mems) = (raft.clone(), initial_members.clone());
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(600)).await;
                    if !r_boot.is_initialized().await.unwrap_or(true) {
                        let _ = r_boot.initialize(mems).await;
                    }
                });
            }
        }

        if !local_client_urls.is_empty() {
            let eng = engine.clone();
            tokio::spawn(async move {
                for _ in 0..20 {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let m = eng.raft.metrics().borrow_watched().clone();
                    if m.current_leader.is_none() { continue; }
                    let already_set = m
                        .membership_config
                        .membership()
                        .get_node(&eng.node_id)
                        .is_some_and(|n| n.client_urls == local_client_urls);
                    if already_set { break; }
                    if eng.execute_admin(ClusterAdminRequest::AnnounceClientUrls {
                        id: eng.node_id,
                        client_urls: local_client_urls.clone(),
                    }).await.is_ok() {
                        break;
                    }
                }
            });
        }

        info!(node_id, peer_addr = %bound_peer_addr, "OpenRaft engine started");
        Ok(engine)
    }

    pub fn peer_addr(&self) -> SocketAddr { self.peer_addr }

    fn leader_url(&self) -> Option<String> {
        let m = self.raft.metrics().borrow_watched().clone();
        let lid = m.current_leader?;
        (lid != self.node_id)
            .then(|| m.membership_config.membership().get_node(&lid).and_then(|n| n.primary_peer_url().map(str::to_string)))?
    }

    fn etcd_members(&self) -> Vec<Member> {
        let m = self.raft.metrics().borrow_watched().clone();
        let mem = m.membership_config.membership();
        let voters: BTreeSet<u64> = mem.voter_ids().collect();
        let mut out: Vec<_> = mem
            .nodes()
            .map(|(&id, n)| Member {
                id,
                name: n.name.clone(),
                peer_ur_ls: n.peer_urls.clone(),
                client_ur_ls: n.client_urls.clone(),
                is_learner: !voters.contains(&id),
            })
            .collect();
        out.sort_by_key(|m| m.id);
        out
    }

    async fn forward_or_wait(&self, hint: Option<String>, attempt: usize, req: &ForwardRequest) -> Result<Option<ForwardResponse>> {
        if let Some(url) = hint.or_else(|| self.leader_url()) {
            return Ok(Some(self.peer_pool.forward(&url, req).await?));
        }
        if attempt + 1 < MAX_FWD_RETRIES {
            tokio::time::sleep(Duration::from_millis(80)).await;
            return Ok(None);
        }
        Err(RetcdError::Internal("etcdserver: no leader available".into()))
    }

    /// Direct Raft write or zero-clone Leader-forward (used by the adaptive `ProposeCoalescer`).
    async fn propose_direct(&self, cmd: Command) -> Result<ApplyResult> {
        // Zero-clone Follower fast path: serialize `&cmd` directly without cloning the `Command::Batch`!
        if let Some(url) = self.leader_url() {
            match self.peer_pool.forward_propose(&url, &cmd).await {
                Ok(r) => return Ok(r),
                Err(RetcdError::Internal(_)) => {}
                Err(app_err) => return Err(app_err),
            }
        }
        let mut cmd_slot = Some(cmd);
        for attempt in 0..MAX_FWD_RETRIES {
            let is_last = attempt + 1 == MAX_FWD_RETRIES;
            // On known Leader happy path, clone only if we might still need to forward on step-down.
            let to_write = if is_last { cmd_slot.take().unwrap() } else { cmd_slot.as_ref().unwrap().clone() };
            match self.raft.client_write(to_write).await {
                Ok(resp) => return match resp.data {
                    RaftResponse::Applied(r) => r,
                    RaftResponse::Blank => Err(RetcdError::Internal("unexpected blank response".into())),
                },
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                    let hint = fwd.leader_node.as_ref().and_then(|n| n.primary_peer_url().map(str::to_string));
                    if let Some(url) = hint.or_else(|| self.leader_url())
                        && let Some(c) = cmd_slot.as_ref()
                    {
                        return self.peer_pool.forward_propose(&url, c).await;
                    }
                    if !is_last {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        continue;
                    }
                    return Err(RetcdError::Internal("etcdserver: no leader available".into()));
                }
                Err(e) => return Err(RetcdError::Internal(format!("raft write: {e}"))),
            }
        }
        Err(RetcdError::Internal("etcdserver: propose exceeded retries".into()))
    }

    /// Acquires an authorized linearizable `(term, index)` read barrier from Leader (local or 17-byte Peer RPC).
    async fn acquire_read_barrier(&self) -> Result<(u64, u64)> {
        if let Some(url) = self.leader_url() {
            match self.peer_pool.forward_read_index(&url).await {
                Ok(pos) => return Ok(pos),
                Err(RetcdError::Internal(_)) => {}
                Err(app_err) => return Err(app_err),
            }
        }
        for attempt in 0..MAX_FWD_RETRIES {
            match self.raft.ensure_linearizable(self.read_policy.clone()).await {
                Ok(read_id) => {
                    let lid = read_id.log_id();
                    return Ok((lid.leader_id.term, lid.index));
                }
                Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(fwd))) => {
                    let hint = fwd.leader_node.as_ref().and_then(|n| n.primary_peer_url().map(str::to_string));
                    if let Some(url) = hint.or_else(|| self.leader_url()) {
                        return self.peer_pool.forward_read_index(&url).await;
                    }
                    if attempt + 1 < MAX_FWD_RETRIES {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        continue;
                    }
                    return Err(RetcdError::Internal("etcdserver: no leader available".into()));
                }
                Err(e) => return Err(RetcdError::Internal(format!("linearizable read: {e}"))),
            }
        }
        Err(RetcdError::Internal("etcdserver: linearizable read exceeded retries".into()))
    }

    /// Waits for a linearizable read barrier AND ensures local state machine caught up to `(term, index)`.
    /// On the Leader in `LeaseRead` mode, skips the `read_barrier_tx` coalescer channel hop directly!
    async fn wait_local_linearizable(&self) -> Result<bool> {
        let (req_term, req_idx) = if self.read_policy == ReadPolicy::LeaseRead && self.is_leader() {
            match self.raft.ensure_linearizable(ReadPolicy::LeaseRead).await {
                Ok(read_id) => {
                    let lid = read_id.log_id();
                    (lid.leader_id.term, lid.index)
                }
                Err(_) => {
                    let (tx, rx) = oneshot::channel();
                    self.read_barrier_tx.send(tx).await.map_err(|_| RetcdError::Stopped)?;
                    rx.await.map_err(|_| RetcdError::Stopped)??
                }
            }
        } else {
            let (tx, rx) = oneshot::channel();
            self.read_barrier_tx.send(tx).await.map_err(|_| RetcdError::Stopped)?;
            rx.await.map_err(|_| RetcdError::Stopped)??
        };

        let (cur_term, cur_idx) = self.state_machine.applied_pos();
        if cur_term >= req_term && cur_idx >= req_idx {
            return Ok(true);
        }
        let mut applied_rx = self.state_machine.subscribe_applied_pos();
        let caught_up = tokio::time::timeout(
            Duration::from_millis(200),
            applied_rx.wait_for(|&(t, i)| t >= req_term && i >= req_idx),
        )
        .await;
        Ok(caught_up.is_ok_and(|r| r.is_ok()))
    }

    async fn linearizable_or_forward<T>(
        &self,
        local_fn: impl FnOnce() -> Result<T>,
        fwd_req: ForwardRequest,
        unwrap_resp: impl FnOnce(ForwardResponse) -> Result<T>,
    ) -> Result<T> {
        if let Some(url) = self.leader_url() {
            match self.peer_pool.forward(&url, &fwd_req).await {
                Ok(resp) => return unwrap_resp(resp),
                Err(RetcdError::Internal(_)) => {}
                Err(app_err) => return Err(app_err),
            }
        }
        let mut local_fn = Some(local_fn);
        for attempt in 0..MAX_FWD_RETRIES {
            match self.raft.ensure_linearizable(self.read_policy.clone()).await {
                Ok(_) => return (local_fn.take().unwrap())(),
                Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(fwd))) => {
                    let hint = fwd.leader_node.as_ref().and_then(|n| n.primary_peer_url().map(str::to_string));
                    if let Some(resp) = self.forward_or_wait(hint, attempt, &fwd_req).await? {
                        return unwrap_resp(resp);
                    }
                }
                Err(e) => return Err(RetcdError::Internal(format!("linearizable read: {e}"))),
            }
        }
        Err(RetcdError::Internal("etcdserver: linearizable read exceeded retries".into()))
    }

    pub async fn execute_admin(&self, req: ClusterAdminRequest) -> Result<ClusterAdminResponse> {
        let fwd = ForwardRequest::Admin(req.clone());
        for attempt in 0..MAX_FWD_RETRIES {
            match self.try_admin_local(&req).await {
                Ok(resp) => return Ok(resp),
                Err(AdminErr::Forward(hint)) => {
                    if let Some(resp) = self.forward_or_wait(hint, attempt, &fwd).await? {
                        return match resp {
                            ForwardResponse::Admin(r) => Ok(r),
                            _ => Err(RetcdError::Internal("unexpected forward admin response".into())),
                        };
                    }
                }
                Err(AdminErr::InProgress) if attempt + 1 < MAX_FWD_RETRIES => {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                Err(AdminErr::InProgress) => return Err(RetcdError::Internal("membership change in progress".into())),
                Err(AdminErr::Err(e)) => return Err(e),
            }
        }
        Err(RetcdError::Internal("admin operation exceeded retries".into()))
    }

    async fn admin_members(&self, req: ClusterAdminRequest) -> Result<Vec<Member>> {
        match self.execute_admin(req).await? {
            ClusterAdminResponse::Members(m) => Ok(m),
            _ => Err(RetcdError::Internal("unexpected admin response".into())),
        }
    }

    async fn try_admin_local(&self, req: &ClusterAdminRequest) -> std::result::Result<ClusterAdminResponse, AdminErr> {
        let _admin_guard = self.admin_lock.lock().await;
        let m = self.raft.metrics().borrow_watched().clone();
        if m.current_leader != Some(self.node_id) {
            let url = m.current_leader.and_then(|lid| m.membership_config.membership().get_node(&lid)).and_then(|n| n.primary_peer_url().map(str::to_string));
            return Err(AdminErr::Forward(url));
        }
        let mem = m.membership_config.membership();
        match req {
            ClusterAdminRequest::MemberAdd { peer_urls, is_learner } => {
                if peer_urls.is_empty() { return Err(AdminErr::Err(RetcdError::InvalidArgument("peerURLs empty".into()))); }
                let existing: BTreeSet<u64> = mem.nodes().map(|(&id, _)| id).collect();
                let new_id = {
                    let mut rng = rand::rng();
                    loop { let v: u64 = rng.random(); if v > 0 && !existing.contains(&v) { break v; } }
                };
                let name = format!("member-{new_id:x}");
                let node = RetcdNode { name: name.clone(), peer_urls: peer_urls.clone(), client_urls: Vec::new() };
                self.raft.add_learner(new_id, node.clone(), false).await.map_err(map_cw)?;
                if !*is_learner {
                    self.raft.change_membership(ChangeMembers::AddVoterIds([new_id].into()), true).await.map_err(map_cw)?;
                }
                Ok(ClusterAdminResponse::MemberAdd {
                    added: Member { id: new_id, name, peer_ur_ls: node.peer_urls, client_ur_ls: Vec::new(), is_learner: *is_learner },
                    members: self.etcd_members(),
                })
            }
            ClusterAdminRequest::MemberRemove { id } => {
                if mem.get_node(id).is_none() { return Err(AdminErr::Err(RetcdError::InvalidArgument(format!("member not found: {id}")))); }
                let edit = if mem.voter_ids().any(|v| v == *id) { ChangeMembers::RemoveVoters([*id].into()) } else { ChangeMembers::RemoveNodes([*id].into()) };
                self.raft.change_membership(edit, false).await.map_err(map_cw)?;
                Ok(ClusterAdminResponse::Members(self.etcd_members()))
            }
            ClusterAdminRequest::MemberUpdate { id, peer_urls } => {
                if peer_urls.is_empty() { return Err(AdminErr::Err(RetcdError::InvalidArgument("peerURLs empty".into()))); }
                let mut updated = mem.get_node(id).ok_or_else(|| AdminErr::Err(RetcdError::InvalidArgument(format!("member not found: {id}"))))?.clone();
                updated.peer_urls = peer_urls.clone();
                self.raft.change_membership(ChangeMembers::SetNodes([(*id, updated)].into()), true).await.map_err(map_cw)?;
                Ok(ClusterAdminResponse::Members(self.etcd_members()))
            }
            ClusterAdminRequest::MemberPromote { id } => {
                if mem.get_node(id).is_none() { return Err(AdminErr::Err(RetcdError::InvalidArgument(format!("member not found: {id}")))); }
                if !mem.voter_ids().any(|v| v == *id) {
                    self.raft.change_membership(ChangeMembers::AddVoterIds([*id].into()), true).await.map_err(map_cw)?;
                }
                Ok(ClusterAdminResponse::Members(self.etcd_members()))
            }
            ClusterAdminRequest::MoveLeader { target_id } => {
                if !mem.voter_ids().any(|v| v == *target_id) {
                    return Err(AdminErr::Err(RetcdError::InvalidArgument(format!("target {target_id} is not a voter"))));
                }
                if *target_id != self.node_id {
                    self.raft.trigger().transfer_leader(*target_id).await.map_err(|e| AdminErr::Err(RetcdError::Internal(e.to_string())))?;
                    let mut rx = self.raft.metrics();
                    let target = *target_id;
                    let _ = tokio::time::timeout(Duration::from_secs(5), async move {
                        while rx.borrow_watched().current_leader != Some(target) {
                            if rx.changed().await.is_err() { break; }
                        }
                    }).await;
                }
                Ok(ClusterAdminResponse::MoveLeader)
            }
            ClusterAdminRequest::AnnounceClientUrls { id, client_urls } => {
                if let Some(existing) = mem.get_node(id) && existing.client_urls != *client_urls {
                    let mut updated = existing.clone();
                    updated.client_urls = client_urls.clone();
                    self.raft.change_membership(ChangeMembers::SetNodes([(*id, updated)].into()), true).await.map_err(map_cw)?;
                }
                Ok(ClusterAdminResponse::Ack)
            }
        }
    }
}

fn spawn_propose_coalescer(
    engine: Arc<OpenRaftEngine>,
    mut rx: mpsc::Receiver<ProposeItem>,
    max_batch: usize,
) -> JoinHandle<()> {
    let sem = Arc::new(Semaphore::new(PROPOSE_PIPELINE_DEPTH));
    tokio::spawn(async move {
        let mut batch = Vec::with_capacity(max_batch);
        while let Some(first) = rx.recv().await {
            let Ok(permit) = sem.clone().acquire_owned().await else { break };
            batch.clear();
            batch.push(first);
            while batch.len() < max_batch {
                match rx.try_recv() {
                    Ok(item) => batch.push(item),
                    Err(_) => break,
                }
            }
            let eng = engine.clone();
            if batch.len() == 1 {
                let (cmd, reply) = batch.pop().unwrap();
                tokio::spawn(async move {
                    let _p = permit;
                    let _ = reply.send(eng.propose_direct(cmd).await);
                });
            } else {
                let mut cmds = Vec::with_capacity(batch.len());
                let mut replies = Vec::with_capacity(batch.len());
                for (c, r) in batch.drain(..) { cmds.push(c); replies.push(r); }
                tokio::spawn(async move {
                    let _p = permit;
                    match eng.propose_direct(Command::Batch(cmds)).await {
                        Ok(ApplyResult::Batch(results)) if results.len() == replies.len() => {
                            for (tx, res) in replies.into_iter().zip(results) { let _ = tx.send(res); }
                        }
                        Ok(_) => {
                            for tx in replies { let _ = tx.send(Err(RetcdError::Internal("unexpected batch reply".into()))); }
                        }
                        Err(e) => {
                            for tx in replies { let _ = tx.send(Err(e.clone())); }
                        }
                    }
                });
            }
        }
    })
}

/// Ping-pong barrier coalescer: every waiter receives a barrier that STARTED strictly AFTER its arrival.
fn spawn_read_barrier_coalescer(
    engine: Arc<OpenRaftEngine>,
    mut rx: mpsc::Receiver<ReadBarrierItem>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut waiters = Vec::with_capacity(256);
        while let Some(first) = rx.recv().await {
            waiters.clear();
            waiters.push(first);
            while waiters.len() < 1024 {
                match rx.try_recv() {
                    Ok(w) => waiters.push(w),
                    Err(_) => break,
                }
            }
            let res = engine.acquire_read_barrier().await;
            for tx in waiters.drain(..) {
                let _ = tx.send(res.clone());
            }
        }
    })
}

enum AdminErr { Forward(Option<String>), InProgress, Err(RetcdError) }

fn map_cw(e: RaftError<TypeConfig, ClientWriteError<TypeConfig>>) -> AdminErr {
    match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(f)) => {
            AdminErr::Forward(f.leader_node.as_ref().and_then(|n| n.primary_peer_url().map(str::to_string)))
        }
        RaftError::APIError(ClientWriteError::ChangeMembershipError(
            openraft::errors::ChangeMembershipError::InProgress(_),
        )) => AdminErr::InProgress,
        other => AdminErr::Err(RetcdError::Internal(other.to_string())),
    }
}

#[async_trait]
impl ConsensusEngine for OpenRaftEngine {
    async fn propose(&self, mut cmd: Command) -> Result<ApplyResult> {
        if let Command::LeaseGrant { id, .. } = &mut cmd && *id == 0 {
            let mut rng = rand::rng();
            *id = loop { let c = (rng.random::<u64>() & 0x7fff_ffff_ffff_ffff) as i64; if c > 0 { break c; } };
        }
        let (tx, rx) = oneshot::channel();
        self.propose_tx.send((cmd, tx)).await.map_err(|_| RetcdError::Stopped)?;
        rx.await.map_err(|_| RetcdError::Stopped)?
    }

    async fn ensure_linearizable_read(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.read_barrier_tx.send(tx).await.map_err(|_| RetcdError::Stopped)?;
        let (req_term, req_idx) = rx.await.map_err(|_| RetcdError::Stopped)??;
        let mut metrics_rx = self.raft.metrics();
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                {
                    let m = metrics_rx.borrow_watched();
                    if m.current_term >= req_term && m.last_applied.is_some_and(|id| id.index >= req_idx) {
                        break;
                    }
                }
                if metrics_rx.changed().await.is_err() { break; }
            }
        }).await;
        Ok(())
    }

    async fn range(&self, req: &RangeRequest) -> Result<RangeResponse> {
        if req.serializable { return self.state_machine.range(req); }
        if self.wait_local_linearizable().await? {
            return self.state_machine.range(req);
        }
        if let Some(url) = self.leader_url() {
            match self.peer_pool.forward_range(&url, req).await {
                Ok(resp) => return Ok(resp),
                Err(RetcdError::Internal(_)) => {}
                Err(app_err) => return Err(app_err),
            }
        }
        self.linearizable_or_forward(
            || self.state_machine.range(req),
            ForwardRequest::Range(req.clone()),
            |r| match r { ForwardResponse::Range(x) => Ok(x), _ => Err(RetcdError::Internal("bad forward range".into())) },
        ).await
    }

    async fn renew_lease(&self, id: i64) -> Result<(ResponseHeader, i64)> {
        let fwd = ForwardRequest::LeaseRenew(id);
        for attempt in 0..MAX_FWD_RETRIES {
            if self.is_leader() { return Ok(self.state_machine.renew_lease(id)); }
            if let Some(resp) = self.forward_or_wait(None, attempt, &fwd).await? {
                return match resp {
                    ForwardResponse::LeaseRenew { header, ttl } => Ok((header, ttl)),
                    _ => Err(RetcdError::Internal("bad forward renew".into())),
                };
            }
        }
        Err(RetcdError::Internal("etcdserver: no leader available for lease keepalive".into()))
    }

    async fn lease_time_to_live(&self, id: i64, keys: bool) -> Result<LeaseTimeToLiveResponse> {
        self.linearizable_or_forward(
            || Ok(self.state_machine.lease_time_to_live(id, keys)),
            ForwardRequest::LeaseTtl { id, keys },
            |r| match r { ForwardResponse::LeaseTtl(x) => Ok(x), _ => Err(RetcdError::Internal("bad forward ttl".into())) },
        ).await
    }

    async fn lease_leases(&self) -> Result<LeaseLeasesResponse> {
        if self.wait_local_linearizable().await? {
            return Ok(self.state_machine.lease_leases());
        }
        self.linearizable_or_forward(
            || Ok(self.state_machine.lease_leases()),
            ForwardRequest::LeaseLeases,
            |r| match r { ForwardResponse::LeaseLeases(x) => Ok(x), _ => Err(RetcdError::Internal("bad forward leases".into())) },
        ).await
    }

    fn is_leader(&self) -> bool { self.raft.metrics().borrow_watched().current_leader == Some(self.node_id) }

    fn cluster_status(&self) -> ClusterStatus {
        let (rm, m) = (self.raft.metrics().borrow_watched().clone(), self.state_machine.meta());
        let mem = rm.membership_config.membership();
        let is_learner = rm.state == openraft::ServerState::Learner
            || (mem.get_node(&self.node_id).is_some() && !mem.voter_ids().any(|v| v == self.node_id));
        ClusterStatus {
            cluster_id: m.cluster_id, member_id: self.node_id, leader_id: rm.current_leader.unwrap_or(0),
            raft_term: rm.current_term.max(m.raft_term), raft_index: rm.last_log_index.unwrap_or(m.applied_index),
            raft_applied_index: rm.last_applied.map_or(m.applied_index, |id| id.index),
            current_revision: m.current_revision, compacted_revision: m.compacted_revision,
            is_learner,
        }
    }

    fn members(&self) -> Vec<Member> { self.etcd_members() }

    async fn member_add(&self, peer_urls: Vec<String>, is_learner: bool) -> Result<(Member, Vec<Member>)> {
        match self.execute_admin(ClusterAdminRequest::MemberAdd { peer_urls, is_learner }).await? {
            ClusterAdminResponse::MemberAdd { added, members } => Ok((added, members)),
            _ => Err(RetcdError::Internal("unexpected admin response".into())),
        }
    }
    async fn member_remove(&self, id: u64) -> Result<Vec<Member>> { self.admin_members(ClusterAdminRequest::MemberRemove { id }).await }
    async fn member_update(&self, id: u64, peer_urls: Vec<String>) -> Result<Vec<Member>> { self.admin_members(ClusterAdminRequest::MemberUpdate { id, peer_urls }).await }
    async fn member_promote(&self, id: u64) -> Result<Vec<Member>> { self.admin_members(ClusterAdminRequest::MemberPromote { id }).await }
    async fn move_leader(&self, target_id: u64) -> Result<()> { self.execute_admin(ClusterAdminRequest::MoveLeader { target_id }).await?; Ok(()) }
    fn state_machine(&self) -> &Arc<RetcdStateMachine> { &self.state_machine }

    async fn shutdown(&self) {
        if self.is_leader() {
            let updates = self.state_machine.collect_all_lease_checkpoints();
            if !updates.is_empty() {
                let _ = tokio::time::timeout(Duration::from_millis(500), self.propose(Command::LeaseCheckpoint { updates })).await;
            }
        }
        let _ = self.peer_shutdown_tx.send(true);
        let handles = std::mem::take(&mut *self.bg_handles.lock().await);
        for mut h in handles {
            if tokio::time::timeout(Duration::from_millis(500), &mut h).await.is_err() {
                h.abort();
                let _ = h.await;
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), self.raft.shutdown()).await;
        let _ = self.log_store.flush_committed().await;
        self.state_machine.drain_pending_compaction();
    }
}

struct PeerRaftService { engine: Arc<OpenRaftEngine> }

fn decode_payload<T: serde::de::DeserializeOwned>(req: Request<RaftPayload>) -> std::result::Result<T, Status> {
    bin_codec::decode(&req.into_inner().data).map_err(|e| Status::invalid_argument(e.to_string()))
}

fn encode_payload<T: serde::Serialize>(val: &T) -> std::result::Result<Response<RaftPayload>, Status> {
    Ok(Response::new(RaftPayload { data: Bytes::from(bin_codec::encode(val).map_err(|e| Status::internal(e.to_string()))?) }))
}

#[tonic::async_trait]
impl PeerRaft for PeerRaftService {
    async fn vote(&self, req: Request<RaftPayload>) -> std::result::Result<Response<RaftPayload>, Status> {
        encode_payload(&self.engine.raft.vote(decode_payload::<VoteRequest<TypeConfig>>(req)?).await.map_err(|e| Status::internal(e.to_string()))?)
    }
    async fn pre_vote(&self, req: Request<RaftPayload>) -> std::result::Result<Response<RaftPayload>, Status> {
        encode_payload(&self.engine.raft.pre_vote(decode_payload::<VoteRequest<TypeConfig>>(req)?).await.map_err(|e| Status::internal(e.to_string()))?)
    }
    async fn append_entries(&self, req: Request<RaftPayload>) -> std::result::Result<Response<RaftPayload>, Status> {
        let wire: StreamAppendResult<TypeConfig> = self.engine.raft.append_entries(decode_payload::<AppendEntriesRequest<TypeConfig>>(req)?).await.map_err(|e| Status::internal(e.to_string()))?.map_err(Into::into);
        encode_payload(&wire)
    }

    type StreamAppendStream = Pin<Box<dyn Stream<Item = std::result::Result<RaftPayload, Status>> + Send + 'static>>;

    /// Native gRPC bidirectional streaming `StreamAppend` directly wired into `Raft::stream_append`.
    async fn stream_append(
        &self,
        req: Request<Streaming<RaftPayload>>,
    ) -> std::result::Result<Response<Self::StreamAppendStream>, Status> {
        let in_stream = req.into_inner().filter_map(|item| {
            item.ok()
                .and_then(|p| bin_codec::decode::<AppendEntriesRequest<TypeConfig>>(&p.data).ok())
        });
        let raft_out = self.engine.raft.stream_append(in_stream);
        let mapped = raft_out.map(|res| {
            let append_res = res.map_err(|e| Status::internal(e.to_string()))?;
            let wire: StreamAppendResult<TypeConfig> = append_res.map_err(Into::into);
            let data = bin_codec::encode(&wire).map_err(|e| Status::internal(e.to_string()))?;
            Ok(RaftPayload { data: Bytes::from(data) })
        });
        Ok(Response::new(Box::pin(mapped)))
    }

    async fn transfer_leader(&self, req: Request<RaftPayload>) -> std::result::Result<Response<RaftPayload>, Status> {
        encode_payload(&self.engine.raft.handle_transfer_leader(decode_payload::<TransferLeaderRequest<TypeConfig>>(req)?).await.map_err(|e| Status::internal(e.to_string()))?)
    }
    async fn install_full_snapshot(&self, req: Request<Streaming<SnapshotChunk>>) -> std::result::Result<Response<RaftPayload>, Status> {
        let mut stream = req.into_inner();
        let seq = self.engine.incoming_snap_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = self.engine.state_machine.store().data_dir().join("snapshots");
        tokio::fs::create_dir_all(&tmp_dir).await.map_err(|e| Status::internal(e.to_string()))?;
        let tmp_path = tmp_dir.join(format!("incoming-{seq}.tmp"));

        let file = tokio::fs::OpenOptions::new()
            .create(true).truncate(true).read(true).write(true)
            .open(&tmp_path).await.map_err(|e| Status::internal(e.to_string()))?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let (mut vote, mut meta) = (None::<RetcdVote>, None::<RetcdSnapshotMeta>);

        while let Some(c) = stream.next().await {
            let c = c?;
            if vote.is_none() && !c.vote_json.is_empty() { vote = Some(bin_codec::decode(&c.vote_json).map_err(|e| Status::invalid_argument(e.to_string()))?); }
            if meta.is_none() && !c.meta_json.is_empty() { meta = Some(bin_codec::decode(&c.meta_json).map_err(|e| Status::invalid_argument(e.to_string()))?); }
            if !c.data.is_empty() {
                writer.write_all(&c.data).await.map_err(|e| Status::internal(e.to_string()))?;
            }
        }
        writer.flush().await.map_err(|e| Status::internal(e.to_string()))?;
        let mut file = writer.into_inner();
        file.seek(SeekFrom::Start(0)).await.map_err(|e| Status::internal(e.to_string()))?;

        let res = self.engine.raft.install_full_snapshot(
            vote.ok_or_else(|| Status::invalid_argument("missing vote"))?,
            RetcdSnapshot { meta: meta.ok_or_else(|| Status::invalid_argument("missing meta"))?, snapshot: file },
        ).await;
        let _ = tokio::fs::remove_file(&tmp_path).await;
        encode_payload(&res.map_err(|e| Status::internal(e.to_string()))?)
    }
    async fn forward(&self, req: Request<RaftPayload>) -> std::result::Result<Response<RaftPayload>, Status> {
        let fwd = decode_forward_req(&req.into_inner().data).map_err(Status::invalid_argument)?;
        let res = match fwd {
            // Avoid double-batching an already-coalesced `Command::Batch` forwarded by a Follower!
            ForwardRequest::Propose(c @ Command::Batch(_)) => self.engine.propose_direct(c).await.map(ForwardResponse::Propose),
            ForwardRequest::Propose(c) => self.engine.propose(c).await.map(ForwardResponse::Propose),
            ForwardRequest::Range(r) => self.engine.range(&r).await.map(ForwardResponse::Range),
            ForwardRequest::ReadIndex => {
                let (tx, rx) = oneshot::channel();
                match self.engine.read_barrier_tx.send(tx).await {
                    Ok(()) => rx.await.unwrap_or(Err(RetcdError::Stopped))
                        .map(|(term, index)| ForwardResponse::ReadIndex { term, index }),
                    Err(_) => Err(RetcdError::Stopped),
                }
            }
            ForwardRequest::LeaseRenew(id) => self.engine.renew_lease(id).await.map(|(header, ttl)| ForwardResponse::LeaseRenew { header, ttl }),
            ForwardRequest::LeaseTtl { id, keys } => self.engine.lease_time_to_live(id, keys).await.map(ForwardResponse::LeaseTtl),
            ForwardRequest::LeaseLeases => self.engine.lease_leases().await.map(ForwardResponse::LeaseLeases),
            ForwardRequest::Admin(a) => self.engine.execute_admin(a).await.map(ForwardResponse::Admin),
        };
        let data = encode_forward_resp(&res).map_err(Status::internal)?;
        Ok(Response::new(RaftPayload { data: Bytes::from(data) }))
    }
}
