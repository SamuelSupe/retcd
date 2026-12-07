use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc as std_mpsc};
use std::time::Instant;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use parking_lot::RwLock;
use tokio::sync::oneshot;

use crate::consensus::raft_types::{RetcdEntry, RetcdLogId, RetcdVote, TypeConfig, bin_codec};
use crate::error::Result;
use crate::metrics::RetcdMetrics;

pub(crate) const WAL_MAGIC: &[u8; 4] = b"RWAL";
pub(crate) const SEGMENT_ROTATE_BYTES: u64 = 16 * 1024 * 1024;
/// Upper bound on a single WAL frame payload (128 MiB) to defend against corrupted length fields causing OOM.
pub(crate) const MAX_WAL_FRAME_BYTES: usize = 128 * 1024 * 1024;
/// Default in-memory WAL entry cache budget (64 MiB); older entries spill transparently to disk segments.
pub const DEFAULT_WAL_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

const TAG_APPEND: u8 = 1;
const TAG_VOTE: u8 = 2;
const TAG_TRUNCATE: u8 = 3;
const TAG_PURGE: u8 = 4;
const TAG_COMMITTED: u8 = 5;

#[derive(Clone, Copy)]
struct FrameLoc {
    seq: u64,
    offset: u64,
    len: u32,
}

enum CachedEntry {
    Hot { entry: RetcdEntry, bytes: usize, loc: FrameLoc },
    Cold { log_id: RetcdLogId, loc: FrameLoc },
}

impl CachedEntry {
    #[inline]
    fn log_id(&self) -> RetcdLogId {
        match self {
            Self::Hot { entry, .. } => entry.log_id(),
            Self::Cold { log_id, .. } => *log_id,
        }
    }
}

struct LogCache {
    vote: Option<RetcdVote>,
    committed: Option<RetcdLogId>,
    last_purged: Option<RetcdLogId>,
    logs: BTreeMap<u64, CachedEntry>,
    hot_fifo: VecDeque<u64>,
    cached_bytes: usize,
    max_cache_bytes: usize,
}

impl LogCache {
    fn new(max_cache_bytes: usize) -> Self {
        Self {
            vote: None,
            committed: None,
            last_purged: None,
            logs: BTreeMap::new(),
            hot_fifo: VecDeque::new(),
            cached_bytes: 0,
            max_cache_bytes,
        }
    }

    fn insert_hot(&mut self, entry: RetcdEntry, bytes: usize, loc: FrameLoc) {
        let idx = entry.index();
        if let Some(CachedEntry::Hot { bytes: old, .. }) = self.logs.insert(
            idx,
            CachedEntry::Hot { entry, bytes, loc },
        ) {
            self.cached_bytes = self.cached_bytes.saturating_sub(old);
        }
        self.cached_bytes = self.cached_bytes.saturating_add(bytes);
        self.hot_fifo.push_back(idx);
        self.evict_over_budget();
    }

    fn evict_over_budget(&mut self) {
        while self.cached_bytes > self.max_cache_bytes {
            let Some(idx) = self.hot_fifo.pop_front() else { break };
            if let Some(slot) = self.logs.get_mut(&idx)
                && let CachedEntry::Hot { entry, bytes, loc } = slot
            {
                let freed = *bytes;
                let cold = CachedEntry::Cold { log_id: entry.log_id(), loc: *loc };
                *slot = cold;
                self.cached_bytes = self.cached_bytes.saturating_sub(freed);
            }
        }
    }

    fn truncate_after(&mut self, start_index: u64) {
        let dropped = self.logs.split_off(&start_index);
        for (_, v) in dropped {
            if let CachedEntry::Hot { bytes, .. } = v {
                self.cached_bytes = self.cached_bytes.saturating_sub(bytes);
            }
        }
    }

    fn purge_through(&mut self, purge_index: u64) {
        let keep = self.logs.split_off(&(purge_index + 1));
        for (_, v) in std::mem::replace(&mut self.logs, keep) {
            if let CachedEntry::Hot { bytes, .. } = v {
                self.cached_bytes = self.cached_bytes.saturating_sub(bytes);
            }
        }
        while self.hot_fifo.front().is_some_and(|&i| i <= purge_index) {
            self.hot_fifo.pop_front();
        }
    }
}

pub(crate) struct SegInfo {
    pub(crate) seq: u64,
    pub(crate) path: PathBuf,
    pub(crate) max_index: u64,
}

enum WalOp {
    Append {
        payload: Vec<u8>,
        max_index: u64,
        committed: Option<Vec<u8>>,
        reply: oneshot::Sender<io::Result<FrameLoc>>,
    },
    Vote { payload: Vec<u8>, reply: oneshot::Sender<io::Result<()>> },
    Truncate { payload: Vec<u8>, reply: oneshot::Sender<io::Result<()>> },
    Purge {
        purge_index: u64,
        purge_payload: Vec<u8>,
        vote_payload: Option<Vec<u8>>,
        committed_payload: Option<Vec<u8>>,
        reply: oneshot::Sender<io::Result<()>>,
    },
    Committed { payload: Vec<u8>, reply: oneshot::Sender<io::Result<()>> },
}

enum PendingReply {
    Unit(oneshot::Sender<io::Result<()>>),
    Append(oneshot::Sender<io::Result<FrameLoc>>, FrameLoc),
}

pub(crate) fn seg_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("seg-{seq:016x}.wal"))
}

/// Fsyncs a directory entry on Unix so newly created or unlinked WAL segments survive power loss.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
    }
    let _ = dir;
    Ok(())
}

pub(crate) fn push_frame(buf: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    let len_le = (payload.len() as u32).to_le_bytes();
    let mut h = crc32fast::Hasher::new();
    h.update(&[tag]);
    h.update(&len_le);
    h.update(payload);
    let crc = h.finalize().to_le_bytes();
    buf.push(tag);
    buf.extend_from_slice(&len_le);
    buf.extend_from_slice(&crc);
    buf.extend_from_slice(payload);
}

pub(crate) fn create_segment(dir: &Path, seq: u64) -> io::Result<(File, PathBuf)> {
    let path = seg_path(dir, seq);
    let mut f = OpenOptions::new().create(true).truncate(true).write(true).open(&path)?;
    f.write_all(WAL_MAGIC)?;
    f.sync_data()?;
    sync_dir(dir)?;
    Ok((f, path))
}

/// Lists existing `seg-*.wal` files in ascending sequence order.
pub(crate) fn list_segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut seg_files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if let Some(name) = path.file_name().and_then(|s| s.to_str())
            && let Some(hex) = name.strip_prefix("seg-").and_then(|s| s.strip_suffix(".wal"))
            && let Ok(seq) = u64::from_str_radix(hex, 16)
        {
            seg_files.push((seq, path));
        }
    }
    seg_files.sort_by_key(|(seq, _)| *seq);
    Ok(seg_files)
}

/// Safely reads all valid CRC32-verified frames from a WAL segment file, returning the good byte offset.
/// Guards against torn/corrupted length fields exceeding remaining file length or `MAX_WAL_FRAME_BYTES` (no OOM).
pub(crate) fn scan_segment_frames(
    path: &Path,
    mut on_frame: impl FnMut(u8, u64, &[u8]) -> bool,
) -> io::Result<u64> {
    let f = File::open(path)?;
    let file_len = f.metadata()?.len();
    if file_len < WAL_MAGIC.len() as u64 {
        return Ok(0);
    }
    let mut r = BufReader::with_capacity(64 * 1024, f);
    let mut magic = [0u8; 4];
    if r.read_exact(&mut magic).is_err() || &magic != WAL_MAGIC {
        return Ok(0);
    }
    let mut offset = WAL_MAGIC.len() as u64;
    let mut hdr = [0u8; 9];
    let mut payload = Vec::new();

    loop {
        if file_len.saturating_sub(offset) < 9 {
            break;
        }
        if r.read_exact(&mut hdr).is_err() {
            break;
        }
        let tag = hdr[0];
        let len = u32::from_le_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(hdr[5..9].try_into().unwrap());
        let rem = file_len.saturating_sub(offset + 9);
        if len > MAX_WAL_FRAME_BYTES || (len as u64) > rem {
            // Torn or corrupted length field: stop cleanly so caller truncates torn tail without OOM.
            break;
        }
        payload.resize(len, 0);
        if r.read_exact(&mut payload).is_err() {
            break;
        }
        let mut h = crc32fast::Hasher::new();
        h.update(&hdr[0..5]);
        h.update(&payload);
        if h.finalize() != expected_crc {
            break;
        }
        if !on_frame(tag, offset, &payload) {
            break;
        }
        offset += 9 + len as u64;
    }
    Ok(offset)
}

/// Repairs a torn tail or headerless active segment so subsequent appends always have a valid `WAL_MAGIC`.
pub(crate) fn repair_active_segment(dir: &Path, path: &Path, good_offset: u64, file_len: u64) -> io::Result<u64> {
    if good_offset == 0 {
        // Empty or corrupt header: rewrite WAL_MAGIC cleanly instead of appending headerless frames!
        let mut f = OpenOptions::new().write(true).truncate(true).open(path)?;
        f.write_all(WAL_MAGIC)?;
        f.sync_data()?;
        sync_dir(dir)?;
        return Ok(WAL_MAGIC.len() as u64);
    }
    if good_offset < file_len {
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(good_offset)?;
        f.sync_data()?;
    }
    Ok(good_offset)
}

fn spawn_wal_writer(
    wal_dir: PathBuf,
    mut file: File,
    mut cur_seq: u64,
    mut cur_size: u64,
    mut segments: Vec<SegInfo>,
    metrics: Option<Arc<RetcdMetrics>>,
) -> std_mpsc::Sender<WalOp> {
    let (tx, rx) = std_mpsc::channel::<WalOp>();
    std::thread::Builder::new()
        .name("retcd-raft-wal".into())
        .spawn(move || {
            let mut buf = Vec::with_capacity(64 * 1024);
            let mut batch: Vec<WalOp> = Vec::with_capacity(64);
            let mut replies: Vec<PendingReply> = Vec::with_capacity(64);
            let mut purge_targets: Vec<u64> = Vec::new();

            while let Ok(first) = rx.recv() {
                batch.clear();
                batch.push(first);
                while batch.len() < 64 {
                    match rx.try_recv() {
                        Ok(op) => batch.push(op),
                        Err(_) => break,
                    }
                }

                buf.clear();
                replies.clear();
                purge_targets.clear();

                for op in batch.drain(..) {
                    match op {
                        WalOp::Append { payload, max_index, committed, reply } => {
                            let frame_off = cur_size + buf.len() as u64;
                            let loc = FrameLoc { seq: cur_seq, offset: frame_off, len: payload.len() as u32 };
                            push_frame(&mut buf, TAG_APPEND, &payload);
                            if let Some(cb) = committed { push_frame(&mut buf, TAG_COMMITTED, &cb); }
                            if let Some(last) = segments.last_mut() { last.max_index = last.max_index.max(max_index); }
                            replies.push(PendingReply::Append(reply, loc));
                        }
                        WalOp::Vote { payload, reply } => {
                            push_frame(&mut buf, TAG_VOTE, &payload);
                            replies.push(PendingReply::Unit(reply));
                        }
                        WalOp::Truncate { payload, reply } => {
                            push_frame(&mut buf, TAG_TRUNCATE, &payload);
                            replies.push(PendingReply::Unit(reply));
                        }
                        WalOp::Committed { payload, reply } => {
                            push_frame(&mut buf, TAG_COMMITTED, &payload);
                            replies.push(PendingReply::Unit(reply));
                        }
                        WalOp::Purge { purge_index, purge_payload, vote_payload, committed_payload, reply } => {
                            if let Some(vp) = vote_payload { push_frame(&mut buf, TAG_VOTE, &vp); }
                            if let Some(cp) = committed_payload { push_frame(&mut buf, TAG_COMMITTED, &cp); }
                            push_frame(&mut buf, TAG_PURGE, &purge_payload);
                            purge_targets.push(purge_index);
                            replies.push(PendingReply::Unit(reply));
                        }
                    }
                }

                let t0 = Instant::now();
                let io_res = file.write_all(&buf).and_then(|()| file.sync_data());
                if let Some(m) = &metrics {
                    m.observe_wal_fsync(t0.elapsed());
                }

                if io_res.is_ok() {
                    cur_size += buf.len() as u64;
                    if let Some(&max_purge) = purge_targets.iter().max() && segments.len() > 1 {
                        let active_seq = cur_seq;
                        let mut removed_any = false;
                        segments.retain(|seg| {
                            if seg.seq != active_seq && seg.max_index <= max_purge {
                                if fs::remove_file(&seg.path).is_ok() {
                                    removed_any = true;
                                }
                                false
                            } else {
                                true
                            }
                        });
                        if removed_any {
                            let _ = sync_dir(&wal_dir);
                        }
                    }
                    if cur_size >= SEGMENT_ROTATE_BYTES {
                        let next_seq = cur_seq + 1;
                        if let Ok((nf, np)) = create_segment(&wal_dir, next_seq) {
                            file = nf;
                            cur_seq = next_seq;
                            cur_size = WAL_MAGIC.len() as u64;
                            segments.push(SegInfo { seq: next_seq, path: np, max_index: 0 });
                        }
                    }
                } else {
                    cur_size = file.metadata().map(|m| m.len()).unwrap_or(cur_size);
                }

                match io_res {
                    Ok(()) => {
                        for r in replies.drain(..) {
                            match r {
                                PendingReply::Unit(tx) => { let _ = tx.send(Ok(())); }
                                PendingReply::Append(tx, loc) => { let _ = tx.send(Ok(loc)); }
                            }
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for r in replies.drain(..) {
                            let err = io::Error::other(msg.clone());
                            match r {
                                PendingReply::Unit(tx) => { let _ = tx.send(Err(err)); }
                                PendingReply::Append(tx, _) => { let _ = tx.send(Err(err)); }
                            }
                        }
                    }
                }
            }
        })
        .expect("spawn retcd-raft-wal thread");
    tx
}

/// High-throughput ETCD-style append-only CRC32 segmented WAL (`wal/seg-*.wal`)
/// with bounded-RAM write-through cache (cold segment read-back), single `sync_data()` per batch,
/// directory `fsync` durability, OOM-safe torn-tail recovery, and O(1) segment GC.
#[derive(Clone)]
pub struct SegmentedRaftWal {
    wal_dir: Arc<PathBuf>,
    writer: Arc<std_mpsc::Sender<WalOp>>,
    cache: Arc<RwLock<LogCache>>,
}

/// Backward-compatible type alias for existing callers and tests.
pub type RedbRaftLogStore = SegmentedRaftWal;

impl SegmentedRaftWal {
    pub fn open(data_dir: &Path) -> Result<Self> {
        Self::open_with_options(data_dir, DEFAULT_WAL_CACHE_MAX_BYTES, None)
    }

    pub fn open_with_options(
        data_dir: &Path,
        max_cache_bytes: usize,
        metrics: Option<Arc<RetcdMetrics>>,
    ) -> Result<Self> {
        let wal_dir = data_dir.join("wal");
        fs::create_dir_all(&wal_dir)?;

        let seg_files = list_segments(&wal_dir)?;
        let mut cache = LogCache::new(max_cache_bytes);
        let mut segments = Vec::new();
        let total_segs = seg_files.len();

        for (i, (seq, path)) in seg_files.into_iter().enumerate() {
            let is_last = i + 1 == total_segs;
            let (good_offset, max_idx) = replay_segment(seq, &path, &mut cache)?;
            let file_len = fs::metadata(&path)?.len();
            if is_last {
                repair_active_segment(&wal_dir, &path, good_offset, file_len)?;
                segments.push(SegInfo { seq, path, max_index: max_idx });
            } else if good_offset == 0 {
                // Corrupt/empty non-active segment: remove cleanly.
                let _ = fs::remove_file(&path);
                let _ = sync_dir(&wal_dir);
            } else {
                segments.push(SegInfo { seq, path, max_index: max_idx });
            }
        }
        if let Some(purged) = cache.last_purged {
            cache.purge_through(purged.index);
        }

        let (file, cur_seq, cur_size) = if let Some(last) = segments.last() {
            let f = OpenOptions::new().append(true).open(&last.path)?;
            let sz = f.metadata()?.len();
            (f, last.seq, sz)
        } else {
            let (f, p) = create_segment(&wal_dir, 1)?;
            segments.push(SegInfo { seq: 1, path: p, max_index: 0 });
            (f, 1, WAL_MAGIC.len() as u64)
        };

        let writer = spawn_wal_writer(wal_dir.clone(), file, cur_seq, cur_size, segments, metrics);
        Ok(Self {
            wal_dir: Arc::new(wal_dir),
            writer: Arc::new(writer),
            cache: Arc::new(RwLock::new(cache)),
        })
    }

    pub fn cached_bytes(&self) -> usize {
        self.cache.read().cached_bytes
    }

    async fn send_wal<T>(&self, make_op: impl FnOnce(oneshot::Sender<io::Result<T>>) -> WalOp) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        self.writer.send(make_op(tx)).map_err(|_| io::Error::other("raft wal thread stopped"))?;
        rx.await.map_err(|_| io::Error::other("raft wal reply dropped"))?
    }

    pub async fn flush_committed(&self) -> io::Result<()> {
        let committed = self.cache.read().committed;
        let payload = bin_codec::encode(&committed).map_err(io::Error::other)?;
        self.send_wal(|reply| WalOp::Committed { payload, reply }).await
    }

    fn read_cold_frame(&self, loc: FrameLoc) -> io::Result<Vec<RetcdEntry>> {
        let path = seg_path(&self.wal_dir, loc.seq);
        let mut f = File::open(path)?;
        f.seek(SeekFrom::Start(loc.offset + 9))?;
        let mut buf = vec![0u8; loc.len as usize];
        f.read_exact(&mut buf)?;
        bin_codec::decode::<Vec<RetcdEntry>>(&buf).map_err(io::Error::other)
    }
}

fn replay_segment(seq: u64, path: &Path, cache: &mut LogCache) -> Result<(u64, u64)> {
    let mut max_idx = 0u64;
    let good_offset = scan_segment_frames(path, |tag, frame_offset, payload| {
        match tag {
            TAG_APPEND => {
                if let Ok(entries) = bin_codec::decode::<Vec<RetcdEntry>>(payload) {
                    let count = entries.len().max(1);
                    let per_entry_bytes = (payload.len() / count).max(64);
                    let loc = FrameLoc { seq, offset: frame_offset, len: payload.len() as u32 };
                    for e in entries {
                        let idx = e.index();
                        max_idx = max_idx.max(idx);
                        cache.insert_hot(e, per_entry_bytes, loc);
                    }
                }
            }
            TAG_VOTE => {
                if let Ok(v) = bin_codec::decode::<RetcdVote>(payload) { cache.vote = Some(v); }
            }
            TAG_TRUNCATE => {
                if let Ok(last) = bin_codec::decode::<Option<RetcdLogId>>(payload) {
                    cache.truncate_after(last.map_or(0, |id| id.index + 1));
                }
            }
            TAG_PURGE => {
                if let Ok(id) = bin_codec::decode::<RetcdLogId>(payload) {
                    cache.last_purged = Some(id);
                    cache.purge_through(id.index);
                }
            }
            TAG_COMMITTED => {
                if let Ok(c) = bin_codec::decode::<Option<RetcdLogId>>(payload) { cache.committed = c; }
            }
            _ => return false,
        }
        true
    })?;
    Ok((good_offset, max_idx))
}

impl RaftLogReader<TypeConfig> for SegmentedRaftWal {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(&mut self, range: RB) -> io::Result<Vec<RetcdEntry>> {
        if matches!((range.start_bound(), range.end_bound()), (Bound::Included(&s), Bound::Excluded(&e)) if s >= e)
            || matches!((range.start_bound(), range.end_bound()), (Bound::Included(&s), Bound::Included(&e)) if s > e)
        {
            return Ok(Vec::new());
        }
        let mut hot_out: Vec<(u64, Option<RetcdEntry>)> = Vec::new();
        let mut cold_locs: Vec<(usize, u64, FrameLoc)> = Vec::new();
        {
            let guard = self.cache.read();
            for (&idx, val) in guard.logs.range(range) {
                match val {
                    CachedEntry::Hot { entry, .. } => hot_out.push((idx, Some(entry.clone()))),
                    CachedEntry::Cold { loc, .. } => {
                        let slot = hot_out.len();
                        hot_out.push((idx, None));
                        cold_locs.push((slot, idx, *loc));
                    }
                }
            }
        }
        if !cold_locs.is_empty() {
            // Read each distinct (seq, offset) cold frame at most once!
            let mut decoded_cache: BTreeMap<(u64, u64), BTreeMap<u64, RetcdEntry>> = BTreeMap::new();
            for (slot, idx, loc) in cold_locs {
                let key = (loc.seq, loc.offset);
                let frame_map = match decoded_cache.entry(key) {
                    std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                    std::collections::btree_map::Entry::Vacant(v) => {
                        let entries = self.read_cold_frame(loc)?;
                        let map: BTreeMap<u64, RetcdEntry> = entries.into_iter().map(|e| (e.index(), e)).collect();
                        v.insert(map)
                    }
                };
                if let Some(entry) = frame_map.get(&idx) {
                    hot_out[slot].1 = Some(entry.clone());
                }
            }
        }
        Ok(hot_out.into_iter().filter_map(|(_, e)| e).collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<RetcdVote>> {
        Ok(self.cache.read().vote)
    }
}

impl RaftLogStorage<TypeConfig> for SegmentedRaftWal {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let c = self.cache.read();
        Ok(LogState {
            last_purged_log_id: c.last_purged,
            last_log_id: c.logs.values().next_back().map(CachedEntry::log_id).or(c.last_purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader { self.clone() }

    async fn save_vote(&mut self, vote: &RetcdVote) -> io::Result<()> {
        let payload = bin_codec::encode(vote).map_err(io::Error::other)?;
        self.send_wal(|reply| WalOp::Vote { payload, reply }).await?;
        self.cache.write().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<RetcdLogId>) -> io::Result<()> {
        self.cache.write().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<RetcdLogId>> {
        Ok(self.cache.read().committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where I: IntoIterator<Item = RetcdEntry> + Send, I::IntoIter: Send {
        let batch: Vec<RetcdEntry> = entries.into_iter().collect();
        let max_index = batch.last().map_or(0, RaftEntry::index);
        let payload = bin_codec::encode(&batch).map_err(io::Error::other)?;
        let payload_len = payload.len();
        let committed = self.cache.read().committed.map(|c| bin_codec::encode(&Some(c))).transpose().map_err(io::Error::other)?;

        let res = self.send_wal(|reply| WalOp::Append { payload, max_index, committed, reply }).await;
        match res {
            Ok(loc) => {
                let per_entry = (payload_len / batch.len().max(1)).max(64);
                let mut cache = self.cache.write();
                for e in batch {
                    cache.insert_hot(e, per_entry, loc);
                }
                drop(cache);
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                callback.io_completed(Err(io::Error::other(e.to_string())));
                Err(e)
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<RetcdLogId>) -> io::Result<()> {
        let payload = bin_codec::encode(&last_log_id).map_err(io::Error::other)?;
        self.send_wal(|reply| WalOp::Truncate { payload, reply }).await?;
        self.cache.write().truncate_after(last_log_id.map_or(0, |id| id.index + 1));
        Ok(())
    }

    async fn purge(&mut self, log_id: RetcdLogId) -> io::Result<()> {
        let (vote_payload, committed_payload) = {
            let c = self.cache.read();
            (
                c.vote.as_ref().map(bin_codec::encode).transpose().map_err(io::Error::other)?,
                c.committed.as_ref().map(|x| bin_codec::encode(&Some(*x))).transpose().map_err(io::Error::other)?,
            )
        };
        let purge_payload = bin_codec::encode(&log_id).map_err(io::Error::other)?;
        self.send_wal(|reply| WalOp::Purge {
            purge_index: log_id.index,
            purge_payload,
            vote_payload,
            committed_payload,
            reply,
        }).await?;
        let mut c = self.cache.write();
        c.last_purged = Some(log_id);
        c.purge_through(log_id.index);
        Ok(())
    }
}
