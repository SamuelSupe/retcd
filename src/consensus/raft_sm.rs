use std::io::{self, SeekFrom};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::StreamExt;
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncSeekExt;

use crate::consensus::raft_types::{
    RaftResponse, RetcdLogId, RetcdSnapshot, RetcdSnapshotMeta, RetcdStoredMembership, TypeConfig,
    bin_codec,
};
use crate::consensus::{LogEntry, RetcdStateMachine};

pub const RAFT_SM_STATE_KEY: &str = "raft_sm_state_v2";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedRaftSmState {
    pub last_applied_log_id: Option<RetcdLogId>,
    pub last_membership: RetcdStoredMembership,
}

type SnapshotFileSlot = Option<(RetcdSnapshotMeta, PathBuf)>;

#[derive(Clone)]
pub struct OpenRaftStateMachine {
    sm: Arc<RetcdStateMachine>,
    raft_state: Arc<Mutex<PersistedRaftSmState>>,
    last_snapshot: Arc<Mutex<SnapshotFileSlot>>,
    snap_seq: Arc<AtomicU64>,
    grace_secs: i64,
}

impl OpenRaftStateMachine {
    pub fn new(sm: Arc<RetcdStateMachine>, grace_secs: i64) -> io::Result<Self> {
        let initial = match sm.store().read_snapshot().and_then(|s| s.get_raft_sm_blob(RAFT_SM_STATE_KEY)).map_err(io::Error::other)? {
            Some(b) => bin_codec::decode(&b).map_err(io::Error::other)?,
            None => PersistedRaftSmState::default(),
        };
        Ok(Self {
            sm,
            raft_state: Arc::new(Mutex::new(initial)),
            last_snapshot: Arc::new(Mutex::new(None)),
            snap_seq: Arc::new(AtomicU64::new(1)),
            grace_secs,
        })
    }

    fn next_snap_path(&self) -> PathBuf {
        let seq = self.snap_seq.fetch_add(1, Ordering::Relaxed);
        self.sm.store().data_dir().join("snapshots").join(format!("raft-snap-{seq}.bin"))
    }

    fn replace_cached_snapshot(&self, meta: RetcdSnapshotMeta, path: PathBuf) {
        let prev = self.last_snapshot.lock().replace((meta, path));
        if let Some((_, old_path)) = prev {
            let _ = std::fs::remove_file(old_path);
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for OpenRaftStateMachine {
    type SnapshotData = tokio::fs::File;

    async fn build_snapshot(&mut self) -> io::Result<RetcdSnapshot> {
        let (sm, fallback_state, path) = (self.sm.clone(), self.raft_state.lock().clone(), self.next_snap_path());
        let export_path = path.clone();
        // Atomic point-in-time export: reads `RAFT_SM_STATE_KEY` + KV/Lease tables from the EXACT SAME
        // `redb::ReadTransaction`, eliminating the concurrency race with `apply()`!
        let (_, raft_blob) = tokio::task::spawn_blocking(move || {
            sm.export_snapshot_file_with_raft_meta(&export_path, Some(RAFT_SM_STATE_KEY))
                .map_err(io::Error::other)
        })
        .await
        .map_err(io::Error::other)??;

        let persisted: PersistedRaftSmState = match raft_blob {
            Some(b) => bin_codec::decode(&b).map_err(io::Error::other)?,
            None => fallback_state,
        };
        let file = tokio::fs::File::open(&path).await?;
        let meta = RetcdSnapshotMeta {
            last_log_id: persisted.last_applied_log_id,
            last_membership: persisted.last_membership,
        };
        self.replace_cached_snapshot(meta.clone(), path);
        Ok(RetcdSnapshot { meta, snapshot: file })
    }
}

impl RaftStateMachine<TypeConfig> for OpenRaftStateMachine {
    type SnapshotData = tokio::fs::File;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<RetcdLogId>, RetcdStoredMembership)> {
        let st = self.raft_state.lock().clone();
        Ok((st.last_applied_log_id, st.last_membership))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where Strm: futures_util::Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + Send {
        let mut drained = Vec::new();
        while let Some(item) = entries.next().await { drained.push(item?); }
        if drained.is_empty() { return Ok(()); }

        let mut st = self.raft_state.lock().clone();
        let (mut normal, mut slots, mut responders) = (Vec::new(), Vec::with_capacity(drained.len()), Vec::with_capacity(drained.len()));
        for (entry, resp) in drained {
            let id = entry.log_id();
            st.last_applied_log_id = Some(id);
            match entry.payload {
                EntryPayload::Blank => slots.push(None),
                EntryPayload::Membership(m) => { st.last_membership = RetcdStoredMembership::new(Some(id), m); slots.push(None); }
                EntryPayload::Normal(command) => {
                    slots.push(Some(normal.len()));
                    normal.push(LogEntry { index: id.index, term: id.leader_id.term, command });
                }
            }
            responders.push(resp);
        }

        let bytes = bin_codec::encode(&st).map_err(io::Error::other)?;
        let (idx, term) = st.last_applied_log_id.map_or((0, 1), |id| (id.index, id.leader_id.term));
        let sm = self.sm.clone();
        let results = tokio::task::spawn_blocking(move || {
            sm.apply_batch_with_raft_meta(&normal, Some((RAFT_SM_STATE_KEY, bytes, idx, term)))
        }).await.map_err(io::Error::other)?;

        *self.raft_state.lock() = st;
        for (slot, tx) in slots.into_iter().zip(responders) {
            if let Some(tx) = tx {
                tx.send(match slot { None => RaftResponse::Blank, Some(i) => RaftResponse::Applied(results[i].clone()) });
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder { self.clone() }

    async fn install_snapshot(&mut self, meta: &RetcdSnapshotMeta, mut snapshot: tokio::fs::File) -> io::Result<()> {
        let dst = self.next_snap_path();
        if let Some(parent) = dst.parent() { tokio::fs::create_dir_all(parent).await?; }
        snapshot.seek(SeekFrom::Start(0)).await?;
        let mut out = tokio::fs::File::create(&dst).await?;
        tokio::io::copy(&mut snapshot, &mut out).await?;
        out.sync_all().await?;
        drop(out);

        let st = PersistedRaftSmState { last_applied_log_id: meta.last_log_id, last_membership: meta.last_membership.clone() };
        let bytes = bin_codec::encode(&st).map_err(io::Error::other)?;
        let (sm, grace, import_path) = (self.sm.clone(), self.grace_secs, dst.clone());
        tokio::task::spawn_blocking(move || sm.install_snapshot_file(&import_path, Some((RAFT_SM_STATE_KEY, &bytes)), grace))
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
        *self.raft_state.lock() = st;
        self.replace_cached_snapshot(meta.clone(), dst);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<RetcdSnapshot>> {
        let cached = self.last_snapshot.lock().clone();
        let Some((meta, path)) = cached else { return Ok(None) };
        match tokio::fs::File::open(&path).await {
            Ok(file) => Ok(Some(RetcdSnapshot { meta, snapshot: file })),
            Err(_) => Ok(None),
        }
    }
}
