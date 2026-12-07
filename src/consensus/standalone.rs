use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use parking_lot::Mutex as SyncMutex;
use redb::Durability;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::consensus::raft_log::{
    SEGMENT_ROTATE_BYTES, SegInfo, WAL_MAGIC, create_segment, list_segments, push_frame,
    repair_active_segment, scan_segment_frames, sync_dir,
};
use crate::consensus::raft_types::bin_codec;
use crate::consensus::{ApplyResult, ClusterStatus, Command, ConsensusEngine, LogEntry, RetcdStateMachine};
use crate::error::{Result, RetcdError};
use crate::metrics::RetcdMetrics;

const TAG_STANDALONE_BATCH: u8 = 1;

#[derive(Serialize, Deserialize)]
struct StandaloneBatchRecord {
    first_index: u64,
    term: u64,
    commands: Vec<Command>,
}

struct StandaloneWal {
    dir: PathBuf,
    file: File,
    cur_seq: u64,
    cur_size: u64,
    segments: Vec<SegInfo>,
    buf: Vec<u8>,
    metrics: Arc<RetcdMetrics>,
}

impl StandaloneWal {
    fn open_and_replay(sm: &RetcdStateMachine) -> Result<Self> {
        let dir = sm.store().data_dir().join("standalone_wal");
        fs::create_dir_all(&dir)?;
        let seg_files = list_segments(&dir)?;
        let base_applied = sm.meta().applied_index;
        let mut replay_entries: Vec<LogEntry> = Vec::new();
        let mut segments = Vec::new();
        let total_segs = seg_files.len();

        for (i, (seq, path)) in seg_files.into_iter().enumerate() {
            let is_last = i + 1 == total_segs;
            let mut max_idx = 0u64;
            let good_offset = scan_segment_frames(&path, |tag, _, payload| {
                if tag != TAG_STANDALONE_BATCH { return false; }
                if let Ok(rec) = bin_codec::decode::<StandaloneBatchRecord>(payload) {
                    for (offset, command) in rec.commands.into_iter().enumerate() {
                        let idx = rec.first_index + offset as u64;
                        max_idx = max_idx.max(idx);
                        if idx > base_applied {
                            replay_entries.push(LogEntry { index: idx, term: rec.term, command });
                        }
                    }
                }
                true
            })?;
            let file_len = fs::metadata(&path)?.len();
            if is_last {
                repair_active_segment(&dir, &path, good_offset, file_len)?;
                segments.push(SegInfo { seq, path, max_index: max_idx });
            } else if good_offset == 0 {
                let _ = fs::remove_file(&path);
                let _ = sync_dir(&dir);
            } else {
                segments.push(SegInfo { seq, path, max_index: max_idx });
            }
        }

        if !replay_entries.is_empty() {
            let _ = sm.apply_batch_with_durability(&replay_entries, Durability::Immediate);
        }

        let (file, cur_seq, cur_size) = if let Some(last) = segments.last() {
            let f = OpenOptions::new().append(true).open(&last.path)?;
            let sz = f.metadata()?.len();
            (f, last.seq, sz)
        } else {
            let (f, p) = create_segment(&dir, 1)?;
            segments.push(SegInfo { seq: 1, path: p, max_index: 0 });
            (f, 1, WAL_MAGIC.len() as u64)
        };

        let mut wal = Self {
            dir, file, cur_seq, cur_size, segments,
            buf: Vec::with_capacity(64 * 1024),
            metrics: sm.metrics().clone(),
        };
        wal.prune_through(sm.meta().applied_index);
        Ok(wal)
    }

    fn append_batch(&mut self, entries: &[LogEntry]) -> Result<()> {
        if entries.is_empty() { return Ok(()); }
        let rec = StandaloneBatchRecord {
            first_index: entries[0].index,
            term: entries[0].term,
            commands: entries.iter().map(|e| e.command.clone()).collect(),
        };
        let payload = bin_codec::encode(&rec).map_err(|e| RetcdError::Storage(e.to_string()))?;
        self.buf.clear();
        push_frame(&mut self.buf, TAG_STANDALONE_BATCH, &payload);

        let t0 = Instant::now();
        self.file.write_all(&self.buf)?;
        self.file.sync_data()?;
        self.metrics.observe_wal_fsync(t0.elapsed());

        self.cur_size += self.buf.len() as u64;
        if let Some(last) = self.segments.last_mut() {
            last.max_index = last.max_index.max(entries.last().unwrap().index);
        }
        if self.cur_size >= SEGMENT_ROTATE_BYTES {
            let next_seq = self.cur_seq + 1;
            if let Ok((nf, np)) = create_segment(&self.dir, next_seq) {
                self.file = nf;
                self.cur_seq = next_seq;
                self.cur_size = WAL_MAGIC.len() as u64;
                self.segments.push(SegInfo { seq: next_seq, path: np, max_index: 0 });
            }
        }
        Ok(())
    }

    fn prune_through(&mut self, synced_index: u64) {
        if self.segments.len() <= 1 { return; }
        let active_seq = self.cur_seq;
        let mut removed = false;
        self.segments.retain(|seg| {
            if seg.seq != active_seq && seg.max_index <= synced_index {
                if fs::remove_file(&seg.path).is_ok() { removed = true; }
                false
            } else {
                true
            }
        });
        if removed { let _ = sync_dir(&self.dir); }
    }
}

struct Proposal {
    command: Command,
    reply: oneshot::Sender<Result<ApplyResult>>,
}

/// Zero-delay adaptive Group Commit standalone engine backed by the same CRC32 segmented append-only WAL
/// (`standalone_wal/seg-*.wal`) + `Durability::None` state-machine writes and periodic durable checkpoints.
pub struct StandaloneEngine {
    state_machine: Arc<RetcdStateMachine>,
    wal: Arc<SyncMutex<StandaloneWal>>,
    tx: mpsc::Sender<Proposal>,
    next_index: Arc<AtomicU64>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl StandaloneEngine {
    pub fn start(state_machine: Arc<RetcdStateMachine>, max_batch_size: usize) -> Result<Arc<Self>> {
        let wal = Arc::new(SyncMutex::new(StandaloneWal::open_and_replay(&state_machine)?));
        let next_index = Arc::new(AtomicU64::new(state_machine.meta().applied_index));
        let (tx, mut rx) = mpsc::channel::<Proposal>(4096);
        let (sm, idx_ctr, cap, wal_bg) = (state_machine.clone(), next_index.clone(), max_batch_size.max(1), wal.clone());

        let handle = tokio::spawn(async move {
            let mut batch = Vec::with_capacity(cap);
            while let Some(first) = rx.recv().await {
                batch.clear();
                batch.push(first);
                while batch.len() < cap {
                    match rx.try_recv() {
                        Ok(p) => batch.push(p),
                        Err(_) => break,
                    }
                }
                let term = sm.meta().raft_term;
                let mut entries = Vec::with_capacity(batch.len());
                let mut replies = Vec::with_capacity(batch.len());
                for p in batch.drain(..) {
                    let index = idx_ctr.fetch_add(1, Ordering::AcqRel) + 1;
                    entries.push(LogEntry { index, term, command: p.command });
                    replies.push(p.reply);
                }
                let (sm_ref, wal_ref) = (sm.clone(), wal_bg.clone());
                let results = tokio::task::spawn_blocking(move || {
                    if let Err(e) = wal_ref.lock().append_batch(&entries) {
                        return (0..entries.len()).map(|_| Err(e.clone())).collect();
                    }
                    sm_ref.apply_batch_with_durability(&entries, Durability::None)
                })
                .await
                .unwrap_or_else(|e| {
                    let msg = format!("worker panic: {e}");
                    (0..replies.len()).map(|_| Err(RetcdError::Internal(msg.clone()))).collect()
                });
                for (reply, res) in replies.into_iter().zip(results) {
                    let _ = reply.send(res);
                }
            }
        });

        Ok(Arc::new(Self { state_machine, wal, tx, next_index, worker: Mutex::new(Some(handle)) }))
    }

    pub fn prune_wal_through(&self, synced_index: u64) {
        self.wal.lock().prune_through(synced_index);
    }

    pub fn data_dir(&self) -> &Path {
        self.state_machine.store().data_dir()
    }
}

#[async_trait]
impl ConsensusEngine for StandaloneEngine {
    async fn propose(&self, cmd: Command) -> Result<ApplyResult> {
        let (reply, rx) = oneshot::channel();
        self.tx.send(Proposal { command: cmd, reply }).await.map_err(|_| RetcdError::Stopped)?;
        rx.await.map_err(|_| RetcdError::Stopped)?
    }

    async fn ensure_linearizable_read(&self) -> Result<()> { Ok(()) }

    fn cluster_status(&self) -> ClusterStatus {
        let m = self.state_machine.meta();
        ClusterStatus {
            cluster_id: m.cluster_id,
            member_id: m.member_id,
            leader_id: m.member_id,
            raft_term: m.raft_term,
            raft_index: self.next_index.load(Ordering::Acquire).max(m.applied_index),
            raft_applied_index: m.applied_index,
            current_revision: m.current_revision,
            compacted_revision: m.compacted_revision,
            is_learner: false,
        }
    }

    fn state_machine(&self) -> &Arc<RetcdStateMachine> { &self.state_machine }

    async fn shutdown(&self) {
        let updates = self.state_machine.collect_all_lease_checkpoints();
        if !updates.is_empty() {
            let _ = self.propose(Command::LeaseCheckpoint { updates }).await;
        }
        if let Some(h) = self.worker.lock().await.take() {
            h.abort();
            let _ = h.await;
        }
        self.state_machine.drain_pending_compaction();
        let synced = self.state_machine.meta().applied_index;
        self.wal.lock().prune_through(synced);
    }
}
