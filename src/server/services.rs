use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use futures_core::Stream;
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{AuthOp, StoredPerm, hash_password, random_secret};
use crate::config::ETCD_COMPAT_VERSION;
use crate::consensus::{ApplyResult, Command, ConsensusEngine};
use crate::error::RetcdError;
use crate::proto::etcdserverpb::{
    *, alarm_request::AlarmAction, auth_server::Auth, cluster_server::Cluster, kv_server::Kv,
    lease_server::Lease, maintenance_server::Maintenance, request_op, watch_request::RequestUnion,
    watch_server::Watch,
};
use crate::proto::healthpb::{
    HealthCheckRequest, HealthCheckResponse, health_check_response::ServingStatus,
    health_server::Health,
};

const SNAPSHOT_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub struct EtcdServices {
    pub engine: Arc<dyn ConsensusEngine>,
    pub member_name: String,
    pub client_urls: Vec<String>,
    pub watcher_channel_capacity: usize,
    pub shutdown_rx: watch::Receiver<bool>,
}

fn token_of<T>(req: &Request<T>) -> Option<&str> {
    req.metadata().get("token").and_then(|v| v.to_str().ok())
}

impl EtcdServices {
    fn hdr(&self) -> Option<ResponseHeader> {
        Some(self.engine.state_machine().response_header())
    }

    fn serving_status(&self) -> i32 {
        if !*self.shutdown_rx.borrow() && self.engine.cluster_status().leader_id != 0 {
            ServingStatus::Serving as i32
        } else {
            ServingStatus::NotServing as i32
        }
    }

    fn check_txn_perms(&self, token: Option<&str>, txn: &TxnRequest) -> Result<(), Status> {
        let auth = self.engine.state_machine().auth();
        if !auth.is_enabled() { return Ok(()); }
        for c in &txn.compare {
            auth.check_range_perm(token, &c.key, &c.range_end, false)?;
        }
        for op in txn.success.iter().chain(&txn.failure) {
            match &op.request {
                Some(request_op::Request::RequestRange(r)) => {
                    auth.check_range_perm(token, &r.key, &r.range_end, false)?;
                }
                Some(request_op::Request::RequestPut(p)) => {
                    auth.check_range_perm(token, &p.key, &[], true)?;
                }
                Some(request_op::Request::RequestDeleteRange(d)) => {
                    auth.check_range_perm(token, &d.key, &d.range_end, true)?;
                }
                Some(request_op::Request::RequestTxn(nested)) => {
                    self.check_txn_perms(token, nested)?;
                }
                None => {}
            }
        }
        Ok(())
    }

    async fn propose_auth(&self, op: AuthOp) -> Result<Option<ResponseHeader>, Status> {
        match self.engine.propose(Command::Auth(op)).await? {
            ApplyResult::Auth(hdr) => Ok(Some(hdr)),
            _ => Err(Status::internal("unexpected auth apply result")),
        }
    }
}

macro_rules! propose_match {
    ($self:expr, $cmd:expr, $pat:path) => {
        match $self.engine.propose($cmd).await? {
            $pat(r) => Ok(Response::new(r)),
            _ => Err(Status::internal("unexpected apply result")),
        }
    };
}

#[tonic::async_trait]
impl Kv for EtcdServices {
    async fn range(&self, req: Request<RangeRequest>) -> Result<Response<RangeResponse>, Status> {
        let t0 = Instant::now();
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() {
            let tok = token_of(&req);
            let r = req.get_ref();
            auth.check_range_perm(tok, &r.key, &r.range_end, false)?;
        }
        let resp = self.engine.range(&req.into_inner()).await?;
        self.engine.state_machine().metrics().observe_grpc_range(t0.elapsed());
        Ok(Response::new(resp))
    }

    async fn put(&self, req: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let t0 = Instant::now();
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() {
            let tok = token_of(&req);
            auth.check_range_perm(tok, &req.get_ref().key, &[], true)?;
        }
        let res = propose_match!(self, Command::Put(req.into_inner()), ApplyResult::Put);
        self.engine.state_machine().metrics().observe_grpc_put(t0.elapsed());
        res
    }

    async fn delete_range(&self, req: Request<DeleteRangeRequest>) -> Result<Response<DeleteRangeResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() {
            let tok = token_of(&req);
            let r = req.get_ref();
            auth.check_range_perm(tok, &r.key, &r.range_end, true)?;
        }
        propose_match!(self, Command::DeleteRange(req.into_inner()), ApplyResult::DeleteRange)
    }

    async fn txn(&self, req: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let t0 = Instant::now();
        if self.engine.state_machine().auth().is_enabled() {
            self.check_txn_perms(token_of(&req), req.get_ref())?;
        }
        let res = propose_match!(self, Command::Txn(req.into_inner()), ApplyResult::Txn);
        self.engine.state_machine().metrics().observe_grpc_txn(t0.elapsed());
        res
    }

    async fn compact(&self, req: Request<CompactionRequest>) -> Result<Response<CompactionResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() {
            auth.check_root(token_of(&req))?;
        }
        propose_match!(self, Command::Compact(req.into_inner()), ApplyResult::Compact)
    }
}

#[tonic::async_trait]
impl Watch for EtcdServices {
    type WatchStream = Pin<Box<dyn Stream<Item = Result<WatchResponse, Status>> + Send + 'static>>;

    async fn watch(&self, req: Request<Streaming<WatchRequest>>) -> Result<Response<Self::WatchStream>, Status> {
        let stream_token = token_of(&req).map(str::to_string);
        let mut in_stream = req.into_inner();
        let (hub, sm) = (self.engine.state_machine().watch_hub().clone(), self.engine.state_machine().clone());
        let (stream_id, cap) = (hub.next_stream_id(), self.watcher_channel_capacity.max(16));
        let mut shutdown_rx = self.shutdown_rx.clone();
        let (resp_tx, resp_rx) = mpsc::channel(cap);

        tokio::spawn(async move {
            let (mut next_id, mut active) = (0i64, HashSet::new());
            loop {
                let msg = tokio::select! {
                    m = in_stream.next() => m,
                    _ = shutdown_rx.changed() => if *shutdown_rx.borrow() { break } else { continue },
                };
                let Some(Ok(wreq)) = msg else { break };
                match wreq.request_union {
                    Some(RequestUnion::CreateRequest(c)) => {
                        if sm.auth().is_enabled()
                            && let Err(err) = sm.auth().check_range_perm(stream_token.as_deref(), &c.key, &c.range_end, false)
                        {
                            let _ = resp_tx.try_send(WatchResponse {
                                header: Some(sm.response_header()), watch_id: -1, created: true, canceled: true,
                                cancel_reason: err.to_string(), ..Default::default()
                            });
                            continue;
                        }
                        let wid = if c.watch_id == 0 {
                            while active.contains(&next_id) { next_id += 1; }
                            let id = next_id;
                            next_id += 1;
                            id
                        } else if active.contains(&c.watch_id) {
                            let _ = resp_tx.try_send(WatchResponse {
                                header: Some(sm.response_header()), watch_id: -1, created: true, canceled: true,
                                cancel_reason: "etcdserver: duplicate watch ID provided on the Watch stream".into(),
                                ..Default::default()
                            });
                            continue;
                        } else { c.watch_id };
                        active.insert(wid);
                        hub.create_watcher(stream_id, wid, &c, resp_tx.clone());
                    }
                    Some(RequestUnion::CancelRequest(c)) => { active.remove(&c.watch_id); hub.cancel_watcher(stream_id, c.watch_id); }
                    Some(RequestUnion::ProgressRequest(_)) => hub.request_progress(stream_id, &resp_tx),
                    None => {}
                }
            }
            hub.remove_stream(stream_id);
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(resp_rx).map(Ok))))
    }
}

#[tonic::async_trait]
impl Lease for EtcdServices {
    async fn lease_grant(&self, req: Request<LeaseGrantRequest>) -> Result<Response<LeaseGrantResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_authenticated(token_of(&req))?; }
        let r = req.into_inner();
        propose_match!(self, Command::LeaseGrant { id: r.id, ttl: r.ttl }, ApplyResult::LeaseGrant)
    }
    async fn lease_revoke(&self, req: Request<LeaseRevokeRequest>) -> Result<Response<LeaseRevokeResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_authenticated(token_of(&req))?; }
        propose_match!(self, Command::LeaseRevoke { id: req.into_inner().id }, ApplyResult::LeaseRevoke)
    }

    type LeaseKeepAliveStream = Pin<Box<dyn Stream<Item = Result<LeaseKeepAliveResponse, Status>> + Send + 'static>>;

    async fn lease_keep_alive(&self, req: Request<Streaming<LeaseKeepAliveRequest>>) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        let (mut in_stream, engine, mut shutdown_rx) = (req.into_inner(), self.engine.clone(), self.shutdown_rx.clone());
        let (tx, rx) = mpsc::channel(128);
        tokio::spawn(async move {
            loop {
                let msg = tokio::select! {
                    m = in_stream.next() => m,
                    _ = shutdown_rx.changed() => if *shutdown_rx.borrow() { break } else { continue },
                };
                let Some(Ok(r)) = msg else { break };
                let (header, ttl) = engine.renew_lease(r.id).await.unwrap_or_else(|_| (engine.state_machine().response_header(), 0));
                if tx.send(Ok(LeaseKeepAliveResponse { header: Some(header), id: r.id, ttl })).await.is_err() { break; }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn lease_time_to_live(&self, req: Request<LeaseTimeToLiveRequest>) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        let r = req.into_inner();
        Ok(Response::new(self.engine.lease_time_to_live(r.id, r.keys).await?))
    }
    async fn lease_leases(&self, _: Request<LeaseLeasesRequest>) -> Result<Response<LeaseLeasesResponse>, Status> {
        Ok(Response::new(self.engine.lease_leases().await?))
    }
}

#[tonic::async_trait]
impl Maintenance for EtcdServices {
    async fn alarm(&self, req: Request<AlarmRequest>) -> Result<Response<AlarmResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let r = req.into_inner();
        let action = AlarmAction::try_from(r.action).unwrap_or(AlarmAction::Get);
        if action == AlarmAction::Get {
            let _ = self.engine.ensure_linearizable_read().await;
            let alarms = self.engine.state_machine().active_alarms(r.member_id, r.alarm);
            return Ok(Response::new(AlarmResponse { header: self.hdr(), alarms }));
        }
        propose_match!(
            self,
            Command::Alarm { action: r.action, member_id: r.member_id, alarm: r.alarm },
            ApplyResult::Alarm
        )
    }

    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        let cs = self.engine.cluster_status();
        let (db_size, db_size_in_use) = self.engine.state_machine().store().db_sizes();
        let errors: Vec<String> = self
            .engine
            .state_machine()
            .active_alarms(0, 0)
            .into_iter()
            .map(|a| format!("memberID:{} alarm:{:?}", a.member_id, AlarmType::try_from(a.alarm).unwrap_or(AlarmType::None)))
            .collect();
        Ok(Response::new(StatusResponse {
            header: self.hdr(), version: ETCD_COMPAT_VERSION.into(), db_size, leader: cs.leader_id,
            raft_index: cs.raft_index, raft_term: cs.raft_term, raft_applied_index: cs.raft_applied_index,
            errors, db_size_in_use, is_learner: cs.is_learner,
        }))
    }

    async fn defragment(&self, req: Request<DefragmentRequest>) -> Result<Response<DefragmentResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let sm = self.engine.state_machine().clone();
        tokio::task::spawn_blocking(move || {
            sm.drain_pending_compaction();
            sm.store().defragment()
        }).await.map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(DefragmentResponse { header: self.hdr() }))
    }

    async fn hash(&self, _: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        let sm = self.engine.state_machine().clone();
        let hash = tokio::task::spawn_blocking(move || sm.hash_kv(None)).await.map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(HashResponse { header: self.hdr(), hash }))
    }

    async fn hash_kv(&self, req: Request<HashKvRequest>) -> Result<Response<HashKvResponse>, Status> {
        let (rev, meta) = (req.into_inner().revision, self.engine.state_machine().meta());
        if rev > meta.current_revision { return Err(RetcdError::FutureRevision.into()); }
        if rev > 0 && rev < meta.compacted_revision { return Err(RetcdError::Compacted(meta.compacted_revision).into()); }
        let sm = self.engine.state_machine().clone();
        let hash = tokio::task::spawn_blocking(move || sm.hash_kv((rev > 0).then_some(rev))).await.map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(HashKvResponse { header: self.hdr(), hash, compact_revision: meta.compacted_revision }))
    }

    type SnapshotStream = Pin<Box<dyn Stream<Item = Result<SnapshotResponse, Status>> + Send + 'static>>;

    /// Zero-temp-file streaming snapshot export directly from `redb::ReadTransaction` into 64 KiB gRPC chunks.
    async fn snapshot(&self, req: Request<SnapshotRequest>) -> Result<Response<Self::SnapshotStream>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let sm = self.engine.state_machine().clone();
        let (tx, rx) = mpsc::channel(8);
        tokio::task::spawn_blocking(move || {
            sm.drain_pending_compaction();
            let header = sm.response_header();
            let mut first = true;
            let res = sm.store().stream_snapshot_chunks(SNAPSHOT_CHUNK_BYTES, |blob, remaining_bytes| {
                let resp = SnapshotResponse {
                    header: first.then_some(header),
                    remaining_bytes,
                    blob,
                };
                first = false;
                Ok(tx.blocking_send(Ok(resp)).is_ok())
            });
            if let Err(err) = res {
                let _ = tx.blocking_send(Err(err.into()));
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn move_leader(&self, req: Request<MoveLeaderRequest>) -> Result<Response<MoveLeaderResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        self.engine.move_leader(req.into_inner().target_id).await?;
        Ok(Response::new(MoveLeaderResponse { header: self.hdr() }))
    }

    async fn downgrade(&self, _: Request<DowngradeRequest>) -> Result<Response<DowngradeResponse>, Status> {
        Err(Status::unimplemented("Downgrade is not supported"))
    }
}

#[tonic::async_trait]
impl Cluster for EtcdServices {
    async fn member_add(&self, req: Request<MemberAddRequest>) -> Result<Response<MemberAddResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let r = req.into_inner();
        let (member, members) = self.engine.member_add(r.peer_ur_ls, r.is_learner).await?;
        Ok(Response::new(MemberAddResponse { header: self.hdr(), member: Some(member), members }))
    }
    async fn member_remove(&self, req: Request<MemberRemoveRequest>) -> Result<Response<MemberRemoveResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        Ok(Response::new(MemberRemoveResponse { header: self.hdr(), members: self.engine.member_remove(req.into_inner().id).await? }))
    }
    async fn member_update(&self, req: Request<MemberUpdateRequest>) -> Result<Response<MemberUpdateResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let r = req.into_inner();
        Ok(Response::new(MemberUpdateResponse { header: self.hdr(), members: self.engine.member_update(r.id, r.peer_ur_ls).await? }))
    }
    async fn member_list(&self, _req: Request<MemberListRequest>) -> Result<Response<MemberListResponse>, Status> {
        let _ = self.engine.ensure_linearizable_read().await;
        let mut members = self.engine.members();
        if members.is_empty() {
            let cs = self.engine.cluster_status();
            members.push(Member { id: cs.member_id, name: self.member_name.clone(), peer_ur_ls: Vec::new(), client_ur_ls: self.client_urls.clone(), is_learner: false });
        }
        Ok(Response::new(MemberListResponse { header: self.hdr(), members }))
    }
    async fn member_promote(&self, req: Request<MemberPromoteRequest>) -> Result<Response<MemberPromoteResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        Ok(Response::new(MemberPromoteResponse { header: self.hdr(), members: self.engine.member_promote(req.into_inner().id).await? }))
    }
}

#[tonic::async_trait]
impl Health for EtcdServices {
    async fn check(&self, _: Request<HealthCheckRequest>) -> Result<Response<HealthCheckResponse>, Status> {
        Ok(Response::new(HealthCheckResponse { status: self.serving_status() }))
    }

    type WatchStream = Pin<Box<dyn Stream<Item = Result<HealthCheckResponse, Status>> + Send + 'static>>;

    async fn watch(&self, _: Request<HealthCheckRequest>) -> Result<Response<Self::WatchStream>, Status> {
        let initial = self.serving_status();
        let mut rx = self.shutdown_rx.clone();
        let (tx, out) = mpsc::channel(4);
        tokio::spawn(async move {
            if tx.send(Ok(HealthCheckResponse { status: initial })).await.is_err() { return; }
            while rx.changed().await.is_ok() {
                if *rx.borrow() {
                    let _ = tx.send(Ok(HealthCheckResponse { status: ServingStatus::NotServing as i32 })).await;
                    break;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(out))))
    }
}

#[tonic::async_trait]
impl Auth for EtcdServices {
    async fn auth_enable(&self, req: Request<AuthEnableRequest>) -> Result<Response<AuthEnableResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let header = self.propose_auth(AuthOp::Enable { token_secret: random_secret() }).await?;
        Ok(Response::new(AuthEnableResponse { header }))
    }

    async fn auth_disable(&self, req: Request<AuthDisableRequest>) -> Result<Response<AuthDisableResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let header = self.propose_auth(AuthOp::Disable).await?;
        Ok(Response::new(AuthDisableResponse { header }))
    }

    async fn auth_status(&self, req: Request<AuthStatusRequest>) -> Result<Response<AuthStatusResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        if auth.is_enabled() { auth.check_root(token_of(&req))?; }
        let _ = self.engine.ensure_linearizable_read().await;
        let (enabled, auth_revision) = auth.status();
        Ok(Response::new(AuthStatusResponse { header: self.hdr(), enabled, auth_revision }))
    }

    async fn authenticate(&self, req: Request<AuthenticateRequest>) -> Result<Response<AuthenticateResponse>, Status> {
        let _ = self.engine.ensure_linearizable_read().await;
        let r = req.into_inner();
        let sm = self.engine.state_machine().clone();
        // Run PBKDF2 password verification on blocking pool so it never stalls Tokio workers.
        let token = tokio::task::spawn_blocking(move || sm.auth().authenticate(&r.name, &r.password))
            .await
            .map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(AuthenticateResponse { header: self.hdr(), token }))
    }

    async fn user_add(&self, req: Request<AuthUserAddRequest>) -> Result<Response<AuthUserAddResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let no_pw = r.options.as_ref().is_some_and(|o| o.no_password);
        let password_hash = if no_pw {
            None
        } else {
            let pw = r.password;
            Some(tokio::task::spawn_blocking(move || hash_password(&pw)).await.map_err(|e| Status::internal(e.to_string()))?)
        };
        let header = self.propose_auth(AuthOp::UserAdd { name: r.name, password_hash }).await?;
        Ok(Response::new(AuthUserAddResponse { header }))
    }

    async fn user_get(&self, req: Request<AuthUserGetRequest>) -> Result<Response<AuthUserGetResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        let caller = auth.check_authenticated(token_of(&req))?;
        let name = req.into_inner().name;
        if auth.is_enabled() && caller != name {
            auth.check_root(None).or_else(|_| {
                let roles = auth.user_get(&caller)?;
                if roles.iter().any(|r| r == "root") { Ok(()) } else { Err(RetcdError::PermissionDenied) }
            })?;
        }
        let _ = self.engine.ensure_linearizable_read().await;
        let roles = auth.user_get(&name)?;
        Ok(Response::new(AuthUserGetResponse { header: self.hdr(), roles }))
    }

    async fn user_list(&self, req: Request<AuthUserListRequest>) -> Result<Response<AuthUserListResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let _ = self.engine.ensure_linearizable_read().await;
        let users = self.engine.state_machine().auth().user_list();
        Ok(Response::new(AuthUserListResponse { header: self.hdr(), users }))
    }

    async fn user_delete(&self, req: Request<AuthUserDeleteRequest>) -> Result<Response<AuthUserDeleteResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let header = self.propose_auth(AuthOp::UserDelete { name: req.into_inner().name }).await?;
        Ok(Response::new(AuthUserDeleteResponse { header }))
    }

    async fn user_change_password(&self, req: Request<AuthUserChangePasswordRequest>) -> Result<Response<AuthUserChangePasswordResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let pw = r.password;
        let password_hash = tokio::task::spawn_blocking(move || hash_password(&pw))
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let header = self.propose_auth(AuthOp::UserChangePassword { name: r.name, password_hash }).await?;
        Ok(Response::new(AuthUserChangePasswordResponse { header }))
    }

    async fn user_grant_role(&self, req: Request<AuthUserGrantRoleRequest>) -> Result<Response<AuthUserGrantRoleResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let header = self.propose_auth(AuthOp::UserGrantRole { user: r.user, role: r.role }).await?;
        Ok(Response::new(AuthUserGrantRoleResponse { header }))
    }

    async fn user_revoke_role(&self, req: Request<AuthUserRevokeRoleRequest>) -> Result<Response<AuthUserRevokeRoleResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let header = self.propose_auth(AuthOp::UserRevokeRole { name: r.name, role: r.role }).await?;
        Ok(Response::new(AuthUserRevokeRoleResponse { header }))
    }

    async fn role_add(&self, req: Request<AuthRoleAddRequest>) -> Result<Response<AuthRoleAddResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let header = self.propose_auth(AuthOp::RoleAdd { name: req.into_inner().name }).await?;
        Ok(Response::new(AuthRoleAddResponse { header }))
    }

    async fn role_get(&self, req: Request<AuthRoleGetRequest>) -> Result<Response<AuthRoleGetResponse>, Status> {
        let auth = self.engine.state_machine().auth();
        let caller = auth.check_authenticated(token_of(&req))?;
        let role = req.into_inner().role;
        if auth.is_enabled() {
            let user_roles = auth.user_get(&caller)?;
            if !user_roles.iter().any(|r| r == "root" || r == &role) {
                return Err(RetcdError::PermissionDenied.into());
            }
        }
        let _ = self.engine.ensure_linearizable_read().await;
        let perm = auth.role_get(&role)?;
        Ok(Response::new(AuthRoleGetResponse { header: self.hdr(), perm }))
    }

    async fn role_list(&self, req: Request<AuthRoleListRequest>) -> Result<Response<AuthRoleListResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let _ = self.engine.ensure_linearizable_read().await;
        let roles = self.engine.state_machine().auth().role_list();
        Ok(Response::new(AuthRoleListResponse { header: self.hdr(), roles }))
    }

    async fn role_delete(&self, req: Request<AuthRoleDeleteRequest>) -> Result<Response<AuthRoleDeleteResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let header = self.propose_auth(AuthOp::RoleDelete { role: req.into_inner().role }).await?;
        Ok(Response::new(AuthRoleDeleteResponse { header }))
    }

    async fn role_grant_permission(&self, req: Request<AuthRoleGrantPermissionRequest>) -> Result<Response<AuthRoleGrantPermissionResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let p = r.perm.ok_or_else(|| Status::invalid_argument("permission is required"))?;
        let header = self.propose_auth(AuthOp::RoleGrantPermission {
            name: r.name,
            perm: StoredPerm { perm_type: p.perm_type, key: p.key.to_vec(), range_end: p.range_end.to_vec() },
        }).await?;
        Ok(Response::new(AuthRoleGrantPermissionResponse { header }))
    }

    async fn role_revoke_permission(&self, req: Request<AuthRoleRevokePermissionRequest>) -> Result<Response<AuthRoleRevokePermissionResponse>, Status> {
        self.engine.state_machine().auth().check_root(token_of(&req))?;
        let r = req.into_inner();
        let header = self.propose_auth(AuthOp::RoleRevokePermission {
            role: r.role,
            key: r.key.to_vec(),
            range_end: r.range_end.to_vec(),
        }).await?;
        Ok(Response::new(AuthRoleRevokePermissionResponse { header }))
    }
}
