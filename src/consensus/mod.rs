pub mod openraft_engine;
pub mod raft_log;
pub mod raft_network;
pub mod raft_sm;
pub mod raft_types;
pub mod standalone;

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use redb::Durability;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::auth::{AuthManager, AuthOp, AuthState};
use crate::config::ServerConfig;
use crate::consensus::raft_types::{bin_codec, prost_serde};
use crate::error::{Result, RetcdError};
use crate::lease::LeaseManager;
use crate::metrics::RetcdMetrics;
use crate::mvcc::{
    BatchOverlay, KvMutation, LeaseMutation, execute_range, key_index::KeyIndex,
    recover_index_from_store, stage_compact, stage_delete_lease_keys, stage_delete_range,
    stage_put, stage_txn,
};
use crate::proto::etcdserverpb::{
    AlarmMember, AlarmResponse, AlarmType, CompactionRequest, CompactionResponse,
    DeleteRangeRequest, DeleteRangeResponse, LeaseGrantResponse, LeaseLeasesResponse,
    LeaseRevokeResponse, LeaseStatus, LeaseTimeToLiveResponse, Member, PutRequest, PutResponse,
    RangeRequest, RangeResponse, ResponseHeader, TxnRequest, TxnResponse,
    alarm_request::AlarmAction, request_op,
};
use crate::storage::{ALARMS_STATE_KEY, AUTH_STATE_KEY, RedbStore, StoreMeta, StoredLeaseRecord};
use crate::watch::WatchHub;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Put(#[serde(with = "prost_serde")] PutRequest),
    DeleteRange(#[serde(with = "prost_serde")] DeleteRangeRequest),
    Txn(#[serde(with = "prost_serde")] TxnRequest),
    Compact(#[serde(with = "prost_serde")] CompactionRequest),
    LeaseGrant { id: i64, ttl: i64 },
    LeaseRevoke { id: i64 },
    LeaseRevokeBatch { ids: Vec<i64> },
    LeaseCheckpoint { updates: Vec<(i64, i64)> },
    Auth(AuthOp),
    Alarm { action: i32, member_id: u64, alarm: i32 },
    Batch(Vec<Command>),
}

impl Command {
    fn contains_txn(&self) -> bool {
        match self {
            Self::Txn(_) => true,
            Self::Batch(cmds) => cmds.iter().any(Self::contains_txn),
            _ => false,
        }
    }

    fn flat_len(&self) -> usize {
        match self {
            Self::Batch(cmds) => cmds.iter().map(Self::flat_len).sum(),
            Self::LeaseRevokeBatch { ids } => ids.len().max(1),
            _ => 1,
        }
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put(_) => f.write_str("Put"),
            Self::DeleteRange(_) => f.write_str("DeleteRange"),
            Self::Txn(_) => f.write_str("Txn"),
            Self::Compact(_) => f.write_str("Compact"),
            Self::LeaseGrant { id, ttl } => write!(f, "LeaseGrant({id},{ttl})"),
            Self::LeaseRevoke { id } => write!(f, "LeaseRevoke({id})"),
            Self::LeaseRevokeBatch { ids } => write!(f, "LeaseRevokeBatch({})", ids.len()),
            Self::LeaseCheckpoint { updates } => write!(f, "LeaseCheckpoint({})", updates.len()),
            Self::Auth(_) => f.write_str("Auth"),
            Self::Alarm { action, .. } => write!(f, "Alarm({action})"),
            Self::Batch(cmds) => write!(f, "Batch({})", cmds.len()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ApplyResult {
    Put(#[serde(with = "prost_serde")] PutResponse),
    DeleteRange(#[serde(with = "prost_serde")] DeleteRangeResponse),
    Txn(#[serde(with = "prost_serde")] TxnResponse),
    Compact(#[serde(with = "prost_serde")] CompactionResponse),
    LeaseGrant(#[serde(with = "prost_serde")] LeaseGrantResponse),
    LeaseRevoke(#[serde(with = "prost_serde")] LeaseRevokeResponse),
    LeaseRevokeBatch,
    LeaseCheckpoint,
    Auth(#[serde(with = "prost_serde")] ResponseHeader),
    Alarm(#[serde(with = "prost_serde")] AlarmResponse),
    Batch(Vec<Result<ApplyResult>>),
}

#[derive(Debug, Clone, Copy)]
pub struct ClusterStatus {
    pub cluster_id: u64,
    pub member_id: u64,
    pub leader_id: u64,
    pub raft_term: u64,
    pub raft_index: u64,
    pub raft_applied_index: u64,
    pub current_revision: i64,
    pub compacted_revision: i64,
    pub is_learner: bool,
}

#[async_trait]
pub trait ConsensusEngine: Send + Sync + 'static {
    async fn propose(&self, cmd: Command) -> Result<ApplyResult>;
    async fn ensure_linearizable_read(&self) -> Result<()>;

    async fn range(&self, req: &RangeRequest) -> Result<RangeResponse> {
        if !req.serializable { self.ensure_linearizable_read().await?; }
        self.state_machine().range(req)
    }
    async fn renew_lease(&self, id: i64) -> Result<(ResponseHeader, i64)> {
        Ok(self.state_machine().renew_lease(id))
    }
    async fn lease_time_to_live(&self, id: i64, keys: bool) -> Result<LeaseTimeToLiveResponse> {
        self.ensure_linearizable_read().await?;
        Ok(self.state_machine().lease_time_to_live(id, keys))
    }
    async fn lease_leases(&self) -> Result<LeaseLeasesResponse> {
        self.ensure_linearizable_read().await?;
        Ok(self.state_machine().lease_leases())
    }

    fn is_leader(&self) -> bool { true }
    fn cluster_status(&self) -> ClusterStatus;
    fn members(&self) -> Vec<Member> { Vec::new() }
    async fn member_add(&self, _: Vec<String>, _: bool) -> Result<(Member, Vec<Member>)> {
        Err(RetcdError::InvalidArgument("MemberAdd requires Raft cluster mode".into()))
    }
    async fn member_remove(&self, _: u64) -> Result<Vec<Member>> {
        Err(RetcdError::InvalidArgument("MemberRemove requires Raft cluster mode".into()))
    }
    async fn member_update(&self, _: u64, _: Vec<String>) -> Result<Vec<Member>> {
        Err(RetcdError::InvalidArgument("MemberUpdate requires Raft cluster mode".into()))
    }
    async fn member_promote(&self, _: u64) -> Result<Vec<Member>> {
        Err(RetcdError::InvalidArgument("MemberPromote requires Raft cluster mode".into()))
    }
    async fn move_leader(&self, _: u64) -> Result<()> {
        Err(RetcdError::InvalidArgument("MoveLeader requires Raft cluster mode".into()))
    }
    fn state_machine(&self) -> &Arc<RetcdStateMachine>;
    async fn shutdown(&self);
}

struct StateMachineInner {
    meta: StoreMeta,
    key_index: KeyIndex,
}

#[derive(Default)]
struct CompactionCursor {
    active_target: i64,
    cursor: Option<Bytes>,
}

/// Lock ordering invariant (strictly deadlock-free):
/// Whenever multiple locks are held simultaneously, ALWAYS acquire `inner` BEFORE `leases`!
/// `renew_lease()` acquires ONLY `leases.write()` (never `inner.write()`), so `KeepAlive` storms never block `Range` reads.
pub struct RetcdStateMachine {
    store: Arc<RedbStore>,
    watch_hub: Arc<WatchHub>,
    metrics: Arc<RetcdMetrics>,
    max_txn_ops: usize,
    max_inline_bytes: usize,
    compaction_batch_size: usize,
    quota_backend_bytes: i64,
    compacted_physical: AtomicI64,
    dirty_since_sync: AtomicBool,
    nospace_active: AtomicBool,
    compaction_worker_lock: Mutex<CompactionCursor>,
    compaction_notify: Arc<Notify>,
    applied_pos_tx: tokio::sync::watch::Sender<(u64, u64)>,
    inner: RwLock<StateMachineInner>,
    leases: RwLock<LeaseManager>,
    auth: AuthManager,
    alarms: RwLock<BTreeSet<(u64, i32)>>,
}

impl RetcdStateMachine {
    pub fn open(config: &ServerConfig, store: Arc<RedbStore>, meta: StoreMeta, metrics: Arc<RetcdMetrics>) -> Result<Arc<Self>> {
        let snap = store.read_snapshot()?;
        let mut leases = LeaseManager::restore_from_records(
            snap.scan_all_leases()?,
            config.min_restart_grace_ttl_secs,
        );
        let auth_state: AuthState = match snap.get_meta_blob(AUTH_STATE_KEY)? {
            Some(b) => bin_codec::decode(&b).unwrap_or_default(),
            None => AuthState::default(),
        };
        let alarm_set: BTreeSet<(u64, i32)> = match snap.get_meta_blob(ALARMS_STATE_KEY)? {
            Some(b) => bin_codec::decode(&b).unwrap_or_default(),
            None => BTreeSet::new(),
        };
        drop(snap);

        let mut key_index = recover_index_from_store(&store, &mut leases, config.max_inline_value_bytes)?;
        if meta.compacted_revision > 0 {
            let stale = key_index.compact(meta.compacted_revision);
            if !stale.is_empty() {
                let mut tx = store.begin_batch_write()?;
                tx.delete_revision_records(&stale)?;
                tx.commit()?;
            }
        }
        metrics.set_revisions(meta.current_revision, meta.compacted_revision);
        metrics.set_live_keys(key_index.live_key_count());
        metrics.set_active_leases(leases.len());
        let watch_hub = WatchHub::new(store.clone(), metrics.clone(), meta, config.watch_fragment_max_bytes);
        let (applied_pos_tx, _) = tokio::sync::watch::channel((meta.raft_term, meta.applied_index));
        let nospace = alarm_set.iter().any(|&(_, a)| a == AlarmType::Nospace as i32);

        Ok(Arc::new(Self {
            store, watch_hub, metrics,
            max_txn_ops: config.max_txn_ops,
            max_inline_bytes: config.max_inline_value_bytes,
            compaction_batch_size: config.compaction_batch_size.max(64),
            quota_backend_bytes: config.quota_backend_bytes,
            compacted_physical: AtomicI64::new(meta.compacted_revision),
            dirty_since_sync: AtomicBool::new(false),
            nospace_active: AtomicBool::new(nospace),
            compaction_worker_lock: Mutex::new(CompactionCursor::default()),
            compaction_notify: Arc::new(Notify::new()),
            applied_pos_tx,
            inner: RwLock::new(StateMachineInner { meta, key_index }),
            leases: RwLock::new(leases),
            auth: AuthManager::new(auth_state, config.auth_token_ttl_secs),
            alarms: RwLock::new(alarm_set),
        }))
    }

    pub fn subscribe_applied_pos(&self) -> tokio::sync::watch::Receiver<(u64, u64)> { self.applied_pos_tx.subscribe() }
    #[inline]
    pub fn applied_pos(&self) -> (u64, u64) { *self.applied_pos_tx.borrow() }

    pub fn store(&self) -> &Arc<RedbStore> { &self.store }
    pub fn watch_hub(&self) -> &Arc<WatchHub> { &self.watch_hub }
    pub fn metrics(&self) -> &Arc<RetcdMetrics> { &self.metrics }
    pub fn auth(&self) -> &AuthManager { &self.auth }
    pub fn meta(&self) -> StoreMeta { self.inner.read().meta }
    pub fn response_header(&self) -> ResponseHeader { self.inner.read().meta.header() }
    pub fn collect_expired_leases(&self, lim: usize) -> Vec<i64> { self.leases.read().collect_expired(Instant::now(), lim) }
    pub fn collect_dirty_lease_checkpoints(&self, lim: usize) -> Vec<(i64, i64)> {
        self.leases.read().collect_dirty_checkpoints(Instant::now(), lim)
    }
    pub fn collect_all_lease_checkpoints(&self) -> Vec<(i64, i64)> {
        self.leases.read().collect_all_checkpoints(Instant::now())
    }

    pub fn active_alarms(&self, filter_member: u64, filter_alarm: i32) -> Vec<AlarmMember> {
        self.alarms
            .read()
            .iter()
            .filter(|&&(m, a)| (filter_member == 0 || m == filter_member) && (filter_alarm == 0 || a == filter_alarm))
            .map(|&(member_id, alarm)| AlarmMember { member_id, alarm })
            .collect()
    }

    pub fn range(&self, req: &RangeRequest) -> Result<RangeResponse> {
        let g = self.inner.read();
        execute_range(&self.store, &g.key_index, g.meta, req)
    }

    /// Acquires ONLY `leases.write()` (never `inner.write()`), so high-frequency `KeepAlive` storms
    /// never block concurrent `Range` reads!
    pub fn renew_lease(&self, id: i64) -> (ResponseHeader, i64) {
        let ttl = self.leases.write().renew(id, Instant::now()).unwrap_or(0);
        (self.response_header(), ttl)
    }

    pub fn lease_time_to_live(&self, id: i64, include_keys: bool) -> LeaseTimeToLiveResponse {
        let header = Some(self.response_header());
        match self.leases.read().time_to_live(id, include_keys, Instant::now()) {
            Some((ttl, granted_ttl, keys)) => LeaseTimeToLiveResponse { header, id, ttl, granted_ttl, keys },
            None => LeaseTimeToLiveResponse { header, id, ttl: -1, granted_ttl: 0, keys: Vec::new() },
        }
    }

    pub fn lease_leases(&self) -> LeaseLeasesResponse {
        let header = Some(self.response_header());
        LeaseLeasesResponse {
            header,
            leases: self.leases.read().list_ids().into_iter().map(|id| LeaseStatus { id }).collect(),
        }
    }

    /// Flushes `retcd.redb` durably ONLY if state-machine mutations occurred since the previous sync.
    /// Returns `Some(applied_index)` if a durable flush occurred.
    pub fn sync_durable_if_dirty(&self) -> Result<Option<u64>> {
        if !self.dirty_since_sync.swap(false, Ordering::AcqRel) {
            return Ok(None);
        }
        if let Err(e) = self.store.sync_durable() {
            self.dirty_since_sync.store(true, Ordering::Release);
            return Err(e);
        }
        Ok(Some(self.meta().applied_index))
    }

    /// Runs one bounded slice of physical compaction (`compaction_batch_size` keys), returning `true` when caught up.
    pub fn compact_one_step(&self, durability: Durability) -> bool {
        let mut st = self.compaction_worker_lock.lock();
        let latest = self.meta().compacted_revision;
        if st.cursor.is_none() {
            if latest <= 0 || self.compacted_physical.load(Ordering::Acquire) >= latest {
                return true;
            }
            st.active_target = latest;
        }
        let target = st.active_target;
        let (pruned, done) = {
            let mut g = self.inner.write();
            g.key_index.compact_chunk(target, &mut st.cursor, self.compaction_batch_size)
        };
        if !pruned.is_empty() && let Ok(mut tx) = self.store.begin_batch_write_with_durability(durability) {
            let _ = tx.delete_revision_records(&pruned);
            if tx.commit().is_ok() && matches!(durability, Durability::None) {
                self.dirty_since_sync.store(true, Ordering::Release);
            }
        }
        if done {
            self.compacted_physical.store(target, Ordering::Release);
            return self.meta().compacted_revision <= target;
        }
        false
    }

    /// Synchronously drains all pending incremental compaction slices (for `physical=true`, `HashKV`, and `Snapshot`).
    pub fn drain_pending_compaction(&self) {
        while !self.compact_one_step(Durability::None) {}
        if self.store.sync_durable().is_ok() {
            self.dirty_since_sync.store(false, Ordering::Release);
        }
    }

    pub async fn run_compaction_loop(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        loop {
            let caught_up = self.compacted_physical.load(Ordering::Acquire) >= self.meta().compacted_revision;
            if caught_up {
                tokio::select! {
                    _ = self.compaction_notify.notified() => {}
                    _ = shutdown.changed() => if *shutdown.borrow() { return; }
                }
            }
            if *shutdown.borrow() { return; }
            let sm = self.clone();
            let done = tokio::task::spawn_blocking(move || sm.compact_one_step(Durability::None))
                .await
                .unwrap_or(true);
            if !done {
                tokio::task::yield_now().await;
            }
        }
    }

    pub fn export_snapshot_file(&self, dst: &Path) -> Result<u64> {
        self.drain_pending_compaction();
        self.store.export_snapshot_file(dst)
    }

    /// Atomic point-in-time snapshot export returning both byte size and `raft_state_key` from ONE `ReadTransaction`.
    pub fn export_snapshot_file_with_raft_meta(
        &self,
        dst: &Path,
        raft_state_key: Option<&'static str>,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        self.drain_pending_compaction();
        self.store.export_snapshot_file_with_raft_meta(dst, raft_state_key)
    }

    pub fn install_snapshot_file(
        &self,
        src: &Path,
        raft_blob: Option<(&'static str, &[u8])>,
        grace: i64,
    ) -> Result<()> {
        let local_id = self.inner.read().meta.member_id;
        let meta = self.store.import_snapshot_file(src, local_id, raft_blob)?;
        let snap = self.store.read_snapshot()?;
        let mut leases = LeaseManager::restore_from_records(snap.scan_all_leases()?, grace);
        let auth_state: AuthState = match snap.get_meta_blob(AUTH_STATE_KEY)? {
            Some(b) => bin_codec::decode(&b).unwrap_or_default(),
            None => AuthState::default(),
        };
        let alarm_set: BTreeSet<(u64, i32)> = match snap.get_meta_blob(ALARMS_STATE_KEY)? {
            Some(b) => bin_codec::decode(&b).unwrap_or_default(),
            None => BTreeSet::new(),
        };
        drop(snap);

        let mut idx = recover_index_from_store(&self.store, &mut leases, self.max_inline_bytes)?;
        if meta.compacted_revision > 0 {
            let _ = idx.compact(meta.compacted_revision);
        }
        let nospace = alarm_set.iter().any(|&(_, a)| a == AlarmType::Nospace as i32);
        {
            let mut st = self.compaction_worker_lock.lock();
            *st = CompactionCursor::default();
            self.compacted_physical.store(meta.compacted_revision, Ordering::Release);
            let mut g = self.inner.write();
            let mut lg = self.leases.write();
            g.meta = meta;
            g.key_index = idx;
            *lg = leases;
            self.metrics.set_revisions(meta.current_revision, meta.compacted_revision);
            self.metrics.set_live_keys(g.key_index.live_key_count());
            self.metrics.set_active_leases(lg.len());
        }
        self.auth.replace_state(auth_state);
        *self.alarms.write() = alarm_set;
        self.nospace_active.store(nospace, Ordering::Release);
        self.dirty_since_sync.store(false, Ordering::Release);
        self.applied_pos_tx.send_replace((meta.raft_term, meta.applied_index));
        self.watch_hub.enqueue_snapshot(meta.cluster_id, meta.current_revision, meta.compacted_revision, meta.raft_term);
        Ok(())
    }

    pub fn hash_kv(&self, max_revision: Option<i64>) -> Result<u32> {
        self.drain_pending_compaction();
        self.store.hash_kv(max_revision)
    }

    pub fn apply_batch(&self, entries: &[LogEntry]) -> Vec<Result<ApplyResult>> {
        self.apply_batch_internal(entries, None, Durability::Immediate)
    }

    pub fn apply_batch_with_durability(&self, entries: &[LogEntry], durability: Durability) -> Vec<Result<ApplyResult>> {
        self.apply_batch_internal(entries, None, durability)
    }

    pub fn apply_batch_with_raft_meta(
        &self,
        entries: &[LogEntry],
        raft_meta: Option<(&'static str, Vec<u8>, u64, u64)>,
    ) -> Vec<Result<ApplyResult>> {
        // Under OpenRaft, committed entries are already durably fsynced in `wal/seg-*.wal`,
        // so `retcd.redb` commits with `Durability::None` and syncs periodically & on snapshot/shutdown!
        self.apply_batch_internal(entries, raft_meta, Durability::None)
    }

    fn check_quota(
        &self,
        member_id: u64,
        alarms_staged: &mut Option<BTreeSet<(u64, i32)>>,
    ) -> Result<()> {
        if self.quota_backend_bytes <= 0 {
            return Ok(());
        }
        let nospace_id = AlarmType::Nospace as i32;
        let already = match alarms_staged.as_ref() {
            Some(set) => set.iter().any(|&(_, a)| a == nospace_id),
            None => self.nospace_active.load(Ordering::Acquire),
        };
        if already {
            return Err(RetcdError::NoSpace);
        }
        if self.store.db_sizes().0 >= self.quota_backend_bytes {
            let set = alarms_staged.get_or_insert_with(|| self.alarms.read().clone());
            set.insert((member_id, nospace_id));
            return Err(RetcdError::NoSpace);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_command(
        &self,
        g: &StateMachineInner,
        leases: &LeaseManager,
        ov: &mut BatchOverlay,
        cmd: &Command,
        force_physical_compact: &mut bool,
        checkpointed_leases: &mut Vec<(i64, i64)>,
        auth_staged: &mut Option<AuthState>,
        alarms_staged: &mut Option<BTreeSet<(u64, i32)>>,
    ) -> Result<ApplyResult> {
        match cmd {
            Command::Put(q) => {
                self.check_quota(ov.meta.member_id, alarms_staged)?;
                stage_put(&self.store, &g.key_index, leases, ov, q).map(ApplyResult::Put)
            }
            Command::DeleteRange(q) => stage_delete_range(&self.store, &g.key_index, leases, ov, q).map(ApplyResult::DeleteRange),
            Command::Txn(q) => {
                if txn_contains_put(q) {
                    self.check_quota(ov.meta.member_id, alarms_staged)?;
                }
                stage_txn(&self.store, &g.key_index, leases, ov, q, self.max_txn_ops).map(ApplyResult::Txn)
            }
            Command::Compact(q) => {
                if q.physical { *force_physical_compact = true; }
                stage_compact(ov, q).map(ApplyResult::Compact)
            }
            Command::LeaseGrant { id, ttl } => {
                self.check_quota(ov.meta.member_id, alarms_staged)?;
                stage_lease_grant(leases, ov, *id, *ttl).map(ApplyResult::LeaseGrant)
            }
            Command::LeaseRevoke { id } => stage_lease_revoke(&self.store, &g.key_index, leases, ov, *id).map(ApplyResult::LeaseRevoke),
            Command::LeaseRevokeBatch { ids } => {
                for &id in ids {
                    let _ = stage_lease_revoke(&self.store, &g.key_index, leases, ov, id);
                }
                Ok(ApplyResult::LeaseRevokeBatch)
            }
            Command::LeaseCheckpoint { updates } => {
                checkpointed_leases.extend_from_slice(updates);
                stage_lease_checkpoint(leases, ov, updates).map(|()| ApplyResult::LeaseCheckpoint)
            }
            Command::Auth(op) => {
                let candidate = auth_staged.get_or_insert_with(|| self.auth.snapshot_state());
                let mut trial = candidate.clone();
                AuthManager::stage_op(&mut trial, op)?;
                *candidate = trial;
                Ok(ApplyResult::Auth(ov.meta.header()))
            }
            Command::Alarm { action, member_id, alarm } => {
                let act = AlarmAction::try_from(*action).unwrap_or(AlarmAction::Get);
                let set = alarms_staged.get_or_insert_with(|| self.alarms.read().clone());
                let target_m = if *member_id == 0 { ov.meta.member_id } else { *member_id };
                let alarms = match act {
                    AlarmAction::Get => set
                        .iter()
                        .filter(|&&(m, a)| (*member_id == 0 || m == *member_id) && (*alarm == 0 || a == *alarm))
                        .map(|&(m, a)| AlarmMember { member_id: m, alarm: a })
                        .collect(),
                    AlarmAction::Activate => {
                        let a = if *alarm == 0 { AlarmType::Nospace as i32 } else { *alarm };
                        set.insert((target_m, a));
                        vec![AlarmMember { member_id: target_m, alarm: a }]
                    }
                    AlarmAction::Deactivate => {
                        let mut removed = Vec::new();
                        set.retain(|&(m, a)| {
                            let hit = (*member_id == 0 || m == *member_id) && (*alarm == 0 || a == *alarm);
                            if hit { removed.push(AlarmMember { member_id: m, alarm: a }); }
                            !hit
                        });
                        removed
                    }
                };
                Ok(ApplyResult::Alarm(AlarmResponse { header: Some(ov.meta.header()), alarms }))
            }
            Command::Batch(cmds) => {
                let mut inner = Vec::with_capacity(cmds.len());
                for c in cmds {
                    inner.push(self.stage_command(
                        g, leases, ov, c, force_physical_compact, checkpointed_leases, auth_staged, alarms_staged,
                    ));
                }
                Ok(ApplyResult::Batch(inner))
            }
        }
    }

    fn apply_batch_internal(
        &self,
        entries: &[LogEntry],
        raft_meta: Option<(&'static str, Vec<u8>, u64, u64)>,
        durability: Durability,
    ) -> Vec<Result<ApplyResult>> {
        if entries.is_empty() && raft_meta.is_none() { return Vec::new(); }
        let t0 = Instant::now();
        let emit_watch = self.watch_hub.has_synced_watchers();
        let track_history = entries.iter().any(|e| e.command.contains_txn());
        let total_cmds: usize = entries.iter().map(|e| e.command.flat_len()).sum();
        let mut force_physical_compact = false;
        let mut checkpointed_leases: Vec<(i64, i64)> = Vec::new();
        let mut auth_staged: Option<AuthState> = None;
        let mut alarms_staged: Option<BTreeSet<(u64, i32)>> = None;

        let staged = (|| -> Result<(Vec<Result<ApplyResult>>, BatchOverlay)> {
            let mut results = Vec::with_capacity(entries.len());
            let overlay = {
                let g = self.inner.read();
                let lg = self.leases.read();
                let mut ov = BatchOverlay::with_capacity(g.meta, emit_watch, track_history, total_cmds);
                for e in entries {
                    ov.meta.applied_index = e.index;
                    ov.meta.raft_term = e.term;
                    let r = self.stage_command(
                        &g, &lg, &mut ov, &e.command,
                        &mut force_physical_compact, &mut checkpointed_leases,
                        &mut auth_staged, &mut alarms_staged,
                    );
                    results.push(r);
                }
                if let Some((_, _, idx, term)) = &raft_meta {
                    ov.meta.applied_index = ov.meta.applied_index.max(*idx);
                    ov.meta.raft_term = ov.meta.raft_term.max(*term);
                }
                ov
            };
            let mut tx = self.store.begin_batch_write_with_durability(durability)?;
            tx.put_revision_records(&overlay.staged_records)?;
            tx.apply_lease_writes(&overlay.lease_puts, &overlay.lease_deletes)?;
            if let Some(a) = &auth_staged {
                let blob = bin_codec::encode(a).map_err(|e| RetcdError::Storage(e.to_string()))?;
                tx.put_meta_blob(AUTH_STATE_KEY, &blob)?;
            }
            if let Some(al) = &alarms_staged {
                let blob = bin_codec::encode(al).map_err(|e| RetcdError::Storage(e.to_string()))?;
                tx.put_meta_blob(ALARMS_STATE_KEY, &blob)?;
            }
            tx.update_meta(&overlay.meta, raft_meta.as_ref().map(|(k, b, _, _)| (*k, b.as_slice())))?;
            tx.commit()?;
            Ok((results, overlay))
        })();

        let (results, ov) = match staged {
            Ok(p) => p,
            Err(err) => return entries.iter().map(|_| Err(RetcdError::Storage(err.to_string()))).collect(),
        };

        if matches!(durability, Durability::None) {
            self.dirty_since_sync.store(true, Ordering::Release);
        }

        let (now, meta, comp) = (Instant::now(), ov.meta, ov.compact_to);
        let need_leases = !ov.lease_mutations.is_empty() || !checkpointed_leases.is_empty();
        {
            let mut g = self.inner.write();
            g.meta = meta;
            if ov.kv_mutations.len() > 16 { g.key_index.reserve_live(ov.kv_mutations.len()); }
            for m in ov.kv_mutations {
                match m {
                    KvMutation::Put { key, rev, kv } => g.key_index.put(key, rev, kv),
                    KvMutation::Delete { key, rev } => g.key_index.tombstone(key, rev),
                }
            }
            if need_leases {
                let mut lg = self.leases.write();
                for lm in ov.lease_mutations {
                    match lm {
                        LeaseMutation::Grant { id, ttl } => lg.insert_granted(id, ttl, now),
                        LeaseMutation::Revoke { id } => { lg.remove(id); }
                        LeaseMutation::Attach { id, key } => lg.attach_key(id, key),
                        LeaseMutation::Detach { id, key } => lg.detach_key(id, &key),
                    }
                }
                if !checkpointed_leases.is_empty() {
                    lg.clear_dirty(&checkpointed_leases);
                }
                self.metrics.set_active_leases(lg.len());
            }
            self.metrics.set_revisions(meta.current_revision, meta.compacted_revision);
            self.metrics.set_live_keys(g.key_index.live_key_count());
        }
        if let Some(a) = auth_staged {
            self.auth.replace_state(a);
        }
        if let Some(al) = alarms_staged {
            let nospace = al.iter().any(|&(_, a)| a == AlarmType::Nospace as i32);
            *self.alarms.write() = al;
            self.nospace_active.store(nospace, Ordering::Release);
        }

        self.applied_pos_tx.send_replace((meta.raft_term, meta.applied_index));
        if let Some(c) = comp {
            self.watch_hub.enqueue_compact(c);
            if force_physical_compact {
                self.drain_pending_compaction();
            } else {
                self.compaction_notify.notify_one();
            }
        }
        self.watch_hub.enqueue_batches(meta.current_revision, meta.raft_term, emit_watch.then_some(ov.watch_batches));
        self.metrics.record_batch(total_cmds);
        self.metrics.observe_apply_batch(t0.elapsed());
        results
    }
}

fn txn_contains_put(txn: &TxnRequest) -> bool {
    txn.success.iter().chain(&txn.failure).any(|op| match &op.request {
        Some(request_op::Request::RequestPut(_)) => true,
        Some(request_op::Request::RequestTxn(nested)) => txn_contains_put(nested),
        _ => false,
    })
}

fn stage_lease_grant(leases: &LeaseManager, ov: &mut BatchOverlay, req_id: i64, req_ttl: i64) -> Result<LeaseGrantResponse> {
    let ttl = LeaseManager::normalize_ttl(req_ttl)?;
    let id = if req_id == 0 { leases.generate_id(&ov.lease_live) } else if ov.lease_ttl(leases, req_id).is_some() {
        return Err(RetcdError::LeaseAlreadyExists);
    } else { req_id };
    ov.lease_live.insert(id, Some(ttl));
    ov.lease_mutations.push(LeaseMutation::Grant { id, ttl });
    ov.lease_puts.push(StoredLeaseRecord { id, granted_ttl_secs: ttl, remaining_ttl_secs: ttl });
    ov.lease_deletes.retain(|&d| d != id);
    Ok(LeaseGrantResponse { header: Some(ov.meta.header()), id, ttl, error: String::new() })
}

fn stage_lease_revoke(s: &RedbStore, b: &KeyIndex, l: &LeaseManager, ov: &mut BatchOverlay, id: i64) -> Result<LeaseRevokeResponse> {
    if id == 0 || ov.lease_ttl(l, id).is_none() { return Err(RetcdError::LeaseNotFound); }
    let keys = ov.keys_for_lease(l, id);
    stage_delete_lease_keys(s, b, l, ov, keys)?;
    ov.lease_live.insert(id, None);
    ov.lease_mutations.push(LeaseMutation::Revoke { id });
    ov.lease_puts.retain(|p| p.id != id);
    ov.lease_deletes.push(id);
    Ok(LeaseRevokeResponse { header: Some(ov.meta.header()) })
}

fn stage_lease_checkpoint(l: &LeaseManager, ov: &mut BatchOverlay, updates: &[(i64, i64)]) -> Result<()> {
    for &(id, rem) in updates {
        if let Some(granted) = ov.lease_ttl(l, id) {
            ov.lease_puts.push(StoredLeaseRecord { id, granted_ttl_secs: granted, remaining_ttl_secs: rem.clamp(1, granted) });
        }
    }
    Ok(())
}
