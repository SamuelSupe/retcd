use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use bytes::Bytes;
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use parking_lot::Mutex;
use prost::Message;
use tokio::sync::{Notify, mpsc};
use tracing::{debug, warn};

use crate::metrics::RetcdMetrics;
use crate::mvcc::RevisionEvents;
use crate::mvcc::range::KeyRange;
use crate::proto::etcdserverpb::{
    ResponseHeader, WatchCreateRequest, WatchResponse, watch_create_request::FilterType,
};
use crate::proto::mvccpb::{self, Event, event::EventType};
use crate::storage::{RedbStore, StoreMeta, StoredRevisionRecord};

const CATCHUP_MAX_REVS: i64 = 256;
const COMPACT_REASON: &str = "mvcc: required revision has been compacted";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WatcherKey {
    pub stream_id: u64,
    pub watch_id: i64,
}

/// Path-compressed Radix Trie for zero-hash, cache-hot O(depth) routing of prefix & `All` Watchers.
#[derive(Default)]
struct PrefixRadixNode {
    edge: Vec<u8>,
    watchers: Vec<WatcherKey>,
    children: Vec<PrefixRadixNode>,
}

#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

impl PrefixRadixNode {
    fn insert(&mut self, rem: &[u8], wk: WatcherKey) {
        if rem.is_empty() {
            if !self.watchers.contains(&wk) { self.watchers.push(wk); }
            return;
        }
        match self.children.binary_search_by_key(&rem[0], |c| c.edge[0]) {
            Err(pos) => self.children.insert(pos, Self { edge: rem.to_vec(), watchers: vec![wk], children: Vec::new() }),
            Ok(idx) => {
                let child = &mut self.children[idx];
                let cp = common_prefix_len(&child.edge, rem);
                if cp == child.edge.len() {
                    child.insert(&rem[cp..], wk);
                    return;
                }
                let suffix = child.edge.split_off(cp);
                let old_w = std::mem::take(&mut child.watchers);
                let old_c = std::mem::take(&mut child.children);
                let split_child = Self { edge: suffix, watchers: old_w, children: old_c };
                if cp == rem.len() {
                    child.watchers.push(wk);
                    child.children.push(split_child);
                } else {
                    let new_leaf = Self { edge: rem[cp..].to_vec(), watchers: vec![wk], children: Vec::new() };
                    if split_child.edge[0] < new_leaf.edge[0] {
                        child.children.push(split_child);
                        child.children.push(new_leaf);
                    } else {
                        child.children.push(new_leaf);
                        child.children.push(split_child);
                    }
                }
            }
        }
    }

    fn remove(&mut self, rem: &[u8], wk: WatcherKey) -> bool {
        if rem.is_empty() {
            if let Some(p) = self.watchers.iter().position(|&x| x == wk) {
                self.watchers.swap_remove(p);
                return true;
            }
            return false;
        }
        let Ok(idx) = self.children.binary_search_by_key(&rem[0], |c| c.edge[0]) else { return false };
        let c = &mut self.children[idx];
        if !rem.starts_with(&c.edge) { return false; }
        let removed = c.remove(&rem[c.edge.len()..], wk);
        if removed {
            if c.watchers.is_empty() && c.children.is_empty() {
                self.children.remove(idx);
            } else if c.watchers.is_empty() && c.children.len() == 1 {
                let only = c.children.pop().unwrap();
                c.edge.extend_from_slice(&only.edge);
                c.watchers = only.watchers;
                c.children = only.children;
            }
        }
        removed
    }

    #[inline]
    fn for_each_matching(&self, mut key: &[u8], mut f: impl FnMut(WatcherKey)) {
        let mut node = self;
        loop {
            for &wk in &node.watchers { f(wk); }
            let Some(&first) = key.first() else { break };
            if node.children.is_empty() { break; }
            let Ok(idx) = node.children.binary_search_by_key(&first, |c| c.edge[0]) else { break };
            let child = &node.children[idx];
            if !key.starts_with(&child.edge) { break; }
            key = &key[child.edge.len()..];
            node = child;
        }
    }

    #[inline]
    fn collect_matching(&self, key: &[u8], out: &mut HashSet<WatcherKey>) {
        self.for_each_matching(key, |wk| { out.insert(wk); });
    }
}

#[derive(Clone)]
struct WatcherEntry {
    key: WatcherKey,
    range: KeyRange,
    prev_kv: bool,
    no_put: bool,
    no_delete: bool,
    progress_notify: bool,
    fragment: bool,
    min_rev: i64,
    tx: mpsc::Sender<WatchResponse>,
}

impl WatcherEntry {
    #[inline]
    fn filter_one(&self, ev: &Event, check_range: bool) -> Option<Event> {
        if check_range && !self.range.contains(&ev.kv.as_ref()?.key) { return None; }
        let ty = EventType::try_from(ev.r#type).unwrap_or(EventType::Put);
        if (self.no_put && ty == EventType::Put) || (self.no_delete && ty == EventType::Delete) {
            return None;
        }
        let mut c = ev.clone();
        if !self.prev_kv { c.prev_kv = None; }
        Some(c)
    }

    fn filter(&self, events: &[Event]) -> Vec<Event> {
        events.iter().filter_map(|ev| self.filter_one(ev, true)).collect()
    }
}

struct WatchHubInner {
    cluster_id: u64,
    member_id: u64,
    raft_term: u64,
    current_rev: i64,
    compacted_rev: i64,
    synced: HashMap<WatcherKey, WatcherEntry>,
    exact_index: HashMap<Bytes, Vec<WatcherKey>>,
    prefix_trie: PrefixRadixNode,
    arbitrary_ranges: HashSet<WatcherKey>,
    unsynced: HashMap<WatcherKey, (WatcherEntry, i64)>,
    /// Secondary O(1) indices for stream disconnect, RequestProgress, and ProgressNotify broadcasts.
    by_stream: HashMap<u64, Vec<WatcherKey>>,
    progress_watchers: HashSet<WatcherKey>,
}

impl WatchHubInner {
    #[inline]
    fn header(&self, rev: i64) -> ResponseHeader {
        ResponseHeader { cluster_id: self.cluster_id, member_id: self.member_id, revision: rev, raft_term: self.raft_term }
    }

    fn track_stream(&mut self, wk: WatcherKey) {
        let list = self.by_stream.entry(wk.stream_id).or_default();
        if !list.contains(&wk) { list.push(wk); }
    }

    fn untrack_stream(&mut self, wk: WatcherKey) {
        if let Some(list) = self.by_stream.get_mut(&wk.stream_id) {
            if let Some(p) = list.iter().position(|&x| x == wk) { list.swap_remove(p); }
            if list.is_empty() { self.by_stream.remove(&wk.stream_id); }
        }
    }

    fn insert_synced(&mut self, entry: WatcherEntry) {
        let wk = entry.key;
        if let Some(k) = entry.range.is_exact() {
            let list = self.exact_index.entry(k.clone()).or_default();
            if !list.contains(&wk) { list.push(wk); }
        } else if let Some(prefix) = entry.range.as_prefix() {
            self.prefix_trie.insert(prefix, wk);
        } else {
            self.arbitrary_ranges.insert(wk);
        }
        if entry.progress_notify {
            self.progress_watchers.insert(wk);
        }
        self.track_stream(wk);
        self.synced.insert(wk, entry);
    }

    fn remove_synced(&mut self, wk: WatcherKey) -> Option<WatcherEntry> {
        let entry = self.synced.remove(&wk)?;
        if let Some(k) = entry.range.is_exact() {
            if let Some(list) = self.exact_index.get_mut(k) {
                if let Some(p) = list.iter().position(|&x| x == wk) { list.swap_remove(p); }
                if list.is_empty() { self.exact_index.remove(k); }
            }
        } else if let Some(prefix) = entry.range.as_prefix() {
            self.prefix_trie.remove(prefix, wk);
        } else {
            self.arbitrary_ranges.remove(&wk);
        }
        self.progress_watchers.remove(&wk);
        Some(entry)
    }

    fn insert_unsynced(&mut self, wk: WatcherKey, entry: WatcherEntry, next_rev: i64) {
        self.track_stream(wk);
        self.unsynced.insert(wk, (entry, next_rev));
    }

    fn remove_unsynced(&mut self, wk: WatcherKey) -> Option<(WatcherEntry, i64)> {
        self.unsynced.remove(&wk)
    }

    fn cancel_lagging_unsynced(&mut self, comp_rev: i64) {
        let hdr = self.header(self.current_rev);
        let lagging: Vec<_> = self.unsynced.iter().filter(|(_, (_, nr))| *nr < comp_rev).map(|(&k, _)| k).collect();
        for wk in lagging {
            if let Some((e, _)) = self.remove_unsynced(wk) {
                self.untrack_stream(wk);
                let _ = e.tx.try_send(ctrl_resp(hdr, wk.watch_id, false, true, comp_rev, COMPACT_REASON));
            }
        }
    }

    fn demote_synced_for_gap(&mut self, old_rev: i64, new_rev: i64) -> bool {
        if new_rev <= old_rev { return false; }
        let wks: Vec<_> = self.synced.iter().filter(|(_, e)| e.min_rev <= new_rev).map(|(&k, _)| k).collect();
        let mut moved = false;
        for wk in wks {
            if let Some(e) = self.remove_synced(wk) {
                let resume = (old_rev + 1).max(e.min_rev);
                self.insert_unsynced(wk, e, resume);
                moved = true;
            }
        }
        moved
    }
}

fn ctrl_resp(hdr: ResponseHeader, watch_id: i64, created: bool, canceled: bool, compact_revision: i64, reason: &str) -> WatchResponse {
    WatchResponse {
        header: Some(hdr), watch_id, created, canceled, compact_revision,
        cancel_reason: reason.to_string(), ..Default::default()
    }
}

pub enum WatchMsg {
    Publish { current_rev: i64, raft_term: u64, batches: Option<Vec<RevisionEvents>> },
    Compact { comp_rev: i64 },
    Snapshot { cluster_id: u64, new_rev: i64, new_comp: i64, term: u64 },
}

pub struct WatchHub {
    store: Arc<RedbStore>,
    metrics: Arc<RetcdMetrics>,
    frag_bytes: usize,
    next_stream_id: AtomicU64,
    has_synced: AtomicBool,
    latest_rev: AtomicI64,
    latest_compacted: AtomicI64,
    latest_term: AtomicU64,
    dispatch_tx: OnceLock<mpsc::UnboundedSender<WatchMsg>>,
    inner: Mutex<WatchHubInner>,
    catchup: Arc<Notify>,
}

impl WatchHub {
    pub fn new(store: Arc<RedbStore>, metrics: Arc<RetcdMetrics>, meta: StoreMeta, frag_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            store, metrics, frag_bytes: frag_bytes.max(16 * 1024),
            next_stream_id: AtomicU64::new(1),
            has_synced: AtomicBool::new(false),
            latest_rev: AtomicI64::new(meta.current_revision),
            latest_compacted: AtomicI64::new(meta.compacted_revision),
            latest_term: AtomicU64::new(meta.raft_term),
            dispatch_tx: OnceLock::new(),
            inner: Mutex::new(WatchHubInner {
                cluster_id: meta.cluster_id, member_id: meta.member_id, raft_term: meta.raft_term,
                current_rev: meta.current_revision, compacted_rev: meta.compacted_revision,
                synced: HashMap::new(), exact_index: HashMap::new(),
                prefix_trie: PrefixRadixNode::default(), arbitrary_ranges: HashSet::new(),
                unsynced: HashMap::new(),
                by_stream: HashMap::new(),
                progress_watchers: HashSet::new(),
            }),
            catchup: Arc::new(Notify::new()),
        })
    }

    /// Enables async off-apply-thread Watch fan-out, returning the receiver for `run_dispatch_loop`.
    pub fn enable_async_dispatch(&self) -> Option<mpsc::UnboundedReceiver<WatchMsg>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.dispatch_tx.set(tx).ok().map(|()| rx)
    }

    pub async fn run_dispatch_loop(
        self: Arc<Self>,
        mut rx: mpsc::UnboundedReceiver<WatchMsg>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        loop {
            let msg = tokio::select! {
                m = rx.recv() => match m { Some(x) => x, None => return },
                _ = shutdown.changed() => if *shutdown.borrow() { return; } else { continue; },
            };
            match msg {
                WatchMsg::Publish { current_rev, raft_term, batches } => {
                    self.publish_batches(current_rev, raft_term, batches);
                }
                WatchMsg::Compact { comp_rev } => self.on_compact(comp_rev),
                WatchMsg::Snapshot { cluster_id, new_rev, new_comp, term } => {
                    self.on_snapshot_installed(cluster_id, new_rev, new_comp, term);
                }
            }
        }
    }

    #[inline]
    pub fn has_synced_watchers(&self) -> bool { self.has_synced.load(Ordering::Acquire) }
    pub fn next_stream_id(&self) -> u64 { self.next_stream_id.fetch_add(1, Ordering::Relaxed) }

    fn sync_counts(&self, inner: &WatchHubInner) {
        self.has_synced.store(!inner.synced.is_empty(), Ordering::Release);
        self.metrics.set_watchers(inner.synced.len(), inner.unsynced.len());
    }

    pub fn create_watcher(&self, stream_id: u64, watch_id: i64, req: &WatchCreateRequest, tx: mpsc::Sender<WatchResponse>) {
        let range = KeyRange::from_etcd_allow_empty_key(req.key.clone(), req.range_end.clone());
        let mut inner = self.inner.lock();
        let cur = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
        let comp = inner.compacted_rev.max(self.latest_compacted.load(Ordering::Acquire));
        let term = inner.raft_term.max(self.latest_term.load(Ordering::Acquire));
        let hdr = ResponseHeader { cluster_id: inner.cluster_id, member_id: inner.member_id, revision: cur, raft_term: term };
        if tx.try_send(ctrl_resp(hdr, watch_id, true, false, 0, "")).is_err() { return; }
        if req.start_revision > 0 && req.start_revision < comp {
            let _ = tx.try_send(ctrl_resp(hdr, watch_id, false, true, comp, COMPACT_REASON));
            return;
        }
        let wk = WatcherKey { stream_id, watch_id };
        let entry = WatcherEntry {
            key: wk, range, prev_kv: req.prev_kv,
            no_put: req.filters.contains(&(FilterType::Noput as i32)),
            no_delete: req.filters.contains(&(FilterType::Nodelete as i32)),
            progress_notify: req.progress_notify, fragment: req.fragment,
            min_rev: if req.start_revision <= 0 { cur + 1 } else { req.start_revision },
            tx,
        };
        if req.start_revision > 0 && req.start_revision <= cur {
            inner.insert_unsynced(wk, entry, req.start_revision);
            self.sync_counts(&inner);
            drop(inner);
            self.catchup.notify_one();
        } else {
            inner.insert_synced(entry);
            self.sync_counts(&inner);
        }
    }

    pub fn cancel_watcher(&self, stream_id: u64, watch_id: i64) {
        let mut inner = self.inner.lock();
        let wk = WatcherKey { stream_id, watch_id };
        if let Some(e) = inner.remove_synced(wk).or_else(|| inner.remove_unsynced(wk).map(|(e, _)| e)) {
            inner.untrack_stream(wk);
            let cur = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
            let _ = e.tx.try_send(ctrl_resp(inner.header(cur), watch_id, false, true, 0, ""));
        }
        self.sync_counts(&inner);
    }

    /// O(watchers_on_stream) disconnect cleanup via `by_stream` secondary index (instead of O(total_watchers)).
    pub fn remove_stream(&self, stream_id: u64) {
        let mut inner = self.inner.lock();
        if let Some(wks) = inner.by_stream.remove(&stream_id) {
            for wk in wks {
                inner.remove_synced(wk);
                inner.remove_unsynced(wk);
            }
        }
        self.sync_counts(&inner);
    }

    /// O(watchers_on_stream) progress reply via `by_stream` secondary index.
    pub fn request_progress(&self, stream_id: u64, fallback_tx: &mpsc::Sender<WatchResponse>) {
        let inner = self.inner.lock();
        let cur = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
        let hdr = inner.header(cur);
        let mut sent = false;
        if let Some(wks) = inner.by_stream.get(&stream_id) {
            for &wk in wks {
                if let Some(e) = inner.synced.get(&wk) {
                    let _ = e.tx.try_send(ctrl_resp(hdr, wk.watch_id, false, false, 0, ""));
                    sent = true;
                }
            }
        }
        if !sent { let _ = fallback_tx.try_send(ctrl_resp(hdr, -1, false, false, 0, "")); }
    }

    /// O(progress_notify_watchers) periodic broadcast (O(1) no-op when no watcher requests progress_notify!).
    pub fn broadcast_progress_notify(&self) {
        let inner = self.inner.lock();
        if inner.progress_watchers.is_empty() { return; }
        let cur = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
        let hdr = inner.header(cur);
        for &wk in &inner.progress_watchers {
            if let Some(e) = inner.synced.get(&wk) {
                let _ = e.tx.try_send(ctrl_resp(hdr, wk.watch_id, false, false, 0, ""));
            }
        }
    }

    /// Non-blocking enqueue for Raft `apply_batch_internal`: atomically publishes latest revision
    /// and offloads fan-out to `run_dispatch_loop` (falls back to synchronous `publish_batches` in direct tests).
    pub fn enqueue_batches(&self, current_rev: i64, raft_term: u64, batches: Option<Vec<RevisionEvents>>) {
        self.latest_rev.fetch_max(current_rev, Ordering::AcqRel);
        self.latest_term.fetch_max(raft_term, Ordering::AcqRel);
        if let Some(tx) = self.dispatch_tx.get() {
            if batches.as_ref().is_some_and(Vec::is_empty) && !self.has_synced_watchers() {
                return;
            }
            if tx.send(WatchMsg::Publish { current_rev, raft_term, batches }).is_ok() {
                return;
            }
            return;
        }
        self.publish_batches(current_rev, raft_term, batches);
    }

    pub fn enqueue_compact(&self, comp_rev: i64) {
        self.latest_compacted.fetch_max(comp_rev, Ordering::AcqRel);
        if let Some(tx) = self.dispatch_tx.get()
            && tx.send(WatchMsg::Compact { comp_rev }).is_ok()
        {
            return;
        }
        self.on_compact(comp_rev);
    }

    pub fn enqueue_snapshot(&self, cluster_id: u64, new_rev: i64, new_comp: i64, term: u64) {
        self.latest_rev.store(new_rev, Ordering::Release);
        self.latest_compacted.store(new_comp, Ordering::Release);
        self.latest_term.store(term, Ordering::Release);
        if let Some(tx) = self.dispatch_tx.get()
            && tx.send(WatchMsg::Snapshot { cluster_id, new_rev, new_comp, term }).is_ok()
        {
            return;
        }
        self.on_snapshot_installed(cluster_id, new_rev, new_comp, term);
    }

    pub fn publish_batches(&self, current_rev: i64, raft_term: u64, batches: Option<Vec<RevisionEvents>>) {
        self.latest_rev.fetch_max(current_rev, Ordering::AcqRel);
        self.latest_term.fetch_max(raft_term, Ordering::AcqRel);
        let mut inner = self.inner.lock();
        let old_rev = inner.current_rev;
        inner.current_rev = inner.current_rev.max(current_rev);
        inner.raft_term = inner.raft_term.max(raft_term);
        let Some(batches) = batches else {
            if inner.demote_synced_for_gap(old_rev, current_rev) {
                self.sync_counts(&inner);
                drop(inner);
                self.catchup.notify_one();
            }
            return;
        };
        if batches.is_empty() || inner.synced.is_empty() { return; }

        let mut demoted_any = false;
        let (mut to_demote, mut to_drop) = (Vec::new(), Vec::new());
        for batch in batches {
            let hdr = inner.header(batch.revision);
            to_demote.clear();
            to_drop.clear();
            if inner.arbitrary_ranges.is_empty() && batch.events.len() == 1 {
                let ev = &batch.events[0];
                if let Some(kv) = &ev.kv {
                    if let Some(list) = inner.exact_index.get(&kv.key) {
                        for &wk in list {
                            deliver_single(&inner, wk, batch.revision, ev, hdr, &mut to_demote, &mut to_drop);
                        }
                    }
                    inner.prefix_trie.for_each_matching(&kv.key, |wk| {
                        deliver_single(&inner, wk, batch.revision, ev, hdr, &mut to_demote, &mut to_drop);
                    });
                }
            } else {
                let mut cands: HashSet<_> = inner.arbitrary_ranges.iter().copied().collect();
                for ev in &batch.events {
                    if let Some(kv) = &ev.kv {
                        if let Some(list) = inner.exact_index.get(&kv.key) {
                            cands.extend(list.iter().copied());
                        }
                        inner.prefix_trie.collect_matching(&kv.key, &mut cands);
                    }
                }
                for wk in cands {
                    deliver(&inner, wk, &batch, hdr, self.frag_bytes, &mut to_demote, &mut to_drop);
                }
            }
            for &wk in &to_drop {
                inner.remove_synced(wk);
                inner.untrack_stream(wk);
            }
            for &wk in &to_demote {
                if let Some(e) = inner.remove_synced(wk) {
                    debug!(stream_id = wk.stream_id, watch_id = wk.watch_id, rev = batch.revision, "Demoting slow watcher");
                    inner.insert_unsynced(wk, e, batch.revision);
                    self.metrics.record_watcher_demotion();
                    demoted_any = true;
                }
            }
        }
        if demoted_any || !to_drop.is_empty() { self.sync_counts(&inner); }
        drop(inner);
        if demoted_any { self.catchup.notify_one(); }
    }

    pub fn on_compact(&self, comp_rev: i64) {
        self.latest_compacted.fetch_max(comp_rev, Ordering::AcqRel);
        let mut inner = self.inner.lock();
        inner.compacted_rev = inner.compacted_rev.max(comp_rev);
        inner.cancel_lagging_unsynced(comp_rev);
        self.sync_counts(&inner);
    }

    pub fn on_snapshot_installed(&self, cluster_id: u64, new_rev: i64, new_comp: i64, term: u64) {
        self.latest_rev.store(new_rev, Ordering::Release);
        self.latest_compacted.store(new_comp, Ordering::Release);
        self.latest_term.store(term, Ordering::Release);
        let mut inner = self.inner.lock();
        let old_rev = inner.current_rev;
        inner.cluster_id = cluster_id;
        inner.current_rev = new_rev;
        inner.compacted_rev = new_comp;
        inner.raft_term = term;
        let need = inner.demote_synced_for_gap(old_rev, new_rev);
        inner.cancel_lagging_unsynced(new_comp);
        self.sync_counts(&inner);
        drop(inner);
        if need { self.catchup.notify_one(); }
    }

    /// Offloads `redb` historical scans to `spawn_blocking` AND coalesces overlapping unsynced
    /// watchers into a single shared disk scan per revision window.
    pub async fn run_catchup_loop(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        loop {
            let (target_rev, comp_rev, hdr_base, mut work) = {
                let inner = self.inner.lock();
                let t = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
                let c = inner.compacted_rev.max(self.latest_compacted.load(Ordering::Acquire));
                let h = ResponseHeader {
                    cluster_id: inner.cluster_id,
                    member_id: inner.member_id,
                    revision: t,
                    raft_term: inner.raft_term.max(self.latest_term.load(Ordering::Acquire)),
                };
                let w: Vec<_> = inner.unsynced.iter().map(|(&wk, (e, nr))| (wk, e.clone(), *nr)).collect();
                (t, c, h, w)
            };
            if work.is_empty() {
                tokio::select! {
                    _ = self.catchup.notified() => {}
                    _ = shutdown.changed() => if *shutdown.borrow() { return; }
                }
                continue;
            }
            if *shutdown.borrow() { return; }

            // Cancel any watchers that fell behind compaction before scanning disk.
            if work.iter().any(|(_, _, nr)| *nr < comp_rev) {
                let mut inner = self.inner.lock();
                inner.cancel_lagging_unsynced(comp_rev);
                self.sync_counts(&inner);
                work.retain(|(_, _, nr)| *nr >= comp_rev);
                if work.is_empty() { continue; }
            }

            // Sort by `next_rev` and coalesce watchers whose catch-up window overlaps into ONE `spawn_blocking` scan!
            work.sort_by_key(|(_, _, nr)| *nr);
            let mut idx = 0;
            while idx < work.len() {
                if *shutdown.borrow() { return; }
                let win_start = work[idx].2;
                let win_end = (win_start + CATCHUP_MAX_REVS - 1).min(target_rev);
                let mut group_end = idx + 1;
                let mut need_prev = work[idx].1.prev_kv;
                while group_end < work.len() && work[group_end].2 <= win_end {
                    need_prev |= work[group_end].1.prev_kv;
                    group_end += 1;
                }

                let store = self.store.clone();
                let scan_res = tokio::task::spawn_blocking(move || {
                    store.read_snapshot().and_then(|s| s.scan_revisions_with_prev(win_start, win_end, need_prev))
                })
                .await;

                let grouped = match scan_res {
                    Ok(Ok(records)) => group_records(records),
                    Ok(Err(e)) => { warn!(error = %e, "Watch catch-up scan failed"); idx = group_end; continue; }
                    Err(e) => { warn!(error = %e, "Watch catch-up task failed"); idx = group_end; continue; }
                };

                for &(wk, ref entry, next_rev) in &work[idx..group_end] {
                    if *shutdown.borrow() { return; }
                    let mut closed = false;
                    for (&rev, events) in grouped.range(next_rev..=win_end) {
                        let matched = entry.filter(events);
                        if matched.is_empty() { continue; }
                        let hdr = ResponseHeader { revision: rev, ..hdr_base };
                        for resp in build_responses(hdr, wk.watch_id, matched, entry.fragment, self.frag_bytes) {
                            if entry.tx.send(resp).await.is_err() { closed = true; break; }
                        }
                        if closed { break; }
                    }
                    let mut inner = self.inner.lock();
                    let cur_live = inner.current_rev.max(self.latest_rev.load(Ordering::Acquire));
                    if closed {
                        inner.remove_unsynced(wk);
                        inner.untrack_stream(wk);
                    } else if let Some((mut cur, _)) = inner.remove_unsynced(wk) {
                        let new_next = win_end + 1;
                        if new_next > cur_live {
                            cur.min_rev = new_next;
                            inner.insert_synced(cur);
                        } else {
                            inner.insert_unsynced(wk, cur, new_next);
                        }
                    }
                    self.sync_counts(&inner);
                }
                idx = group_end;
            }
        }
    }
}

/// Zero-overhead single-event delivery (already range-matched via `exact_index` or `prefix_trie`).
#[inline]
fn deliver_single(
    inner: &WatchHubInner,
    wk: WatcherKey,
    rev: i64,
    ev: &Event,
    hdr: ResponseHeader,
    to_demote: &mut Vec<WatcherKey>,
    to_drop: &mut Vec<WatcherKey>,
) {
    let Some(entry) = inner.synced.get(&wk) else { return };
    if rev < entry.min_rev { return; }
    let Some(filtered) = entry.filter_one(ev, false) else { return };
    let resp = WatchResponse { header: Some(hdr), watch_id: wk.watch_id, events: vec![filtered], ..Default::default() };
    match entry.tx.try_send(resp) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => to_demote.push(wk),
        Err(mpsc::error::TrySendError::Closed(_)) => to_drop.push(wk),
    }
}

fn deliver(
    inner: &WatchHubInner,
    wk: WatcherKey,
    batch: &RevisionEvents,
    hdr: ResponseHeader,
    frag: usize,
    to_demote: &mut Vec<WatcherKey>,
    to_drop: &mut Vec<WatcherKey>,
) {
    let Some(entry) = inner.synced.get(&wk) else { return };
    if batch.revision < entry.min_rev { return; }
    let matched = entry.filter(&batch.events);
    if matched.is_empty() { return; }
    let resps = build_responses(hdr, wk.watch_id, matched, entry.fragment, frag);
    match entry.tx.try_reserve_many(resps.len()) {
        Ok(permits) => for (p, r) in permits.zip(resps) { p.send(r); },
        Err(mpsc::error::TrySendError::Full(_)) => to_demote.push(wk),
        Err(mpsc::error::TrySendError::Closed(_)) => to_drop.push(wk),
    }
}

fn group_records(records: Vec<(StoredRevisionRecord, Option<mvccpb::KeyValue>)>) -> BTreeMap<i64, Vec<Event>> {
    let mut g: BTreeMap<i64, Vec<Event>> = BTreeMap::new();
    for (r, prev_kv) in records {
        let ty = if r.is_tombstone { EventType::Delete } else { EventType::Put } as i32;
        g.entry(r.main_revision).or_default().push(Event { r#type: ty, kv: r.kv, prev_kv });
    }
    g
}

fn build_responses(hdr: ResponseHeader, watch_id: i64, events: Vec<Event>, fragment: bool, max_bytes: usize) -> Vec<WatchResponse> {
    if !fragment || events.len() <= 1 {
        return vec![WatchResponse { header: Some(hdr), watch_id, events, ..Default::default() }];
    }
    let (mut chunks, mut cur, mut bytes) = (Vec::new(), Vec::new(), 0usize);
    for ev in events {
        let sz = ev.encoded_len();
        if !cur.is_empty() && bytes + sz > max_bytes {
            chunks.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        bytes += sz;
        cur.push(ev);
    }
    if !cur.is_empty() { chunks.push(cur); }
    let n = chunks.len();
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, events)| WatchResponse { header: Some(hdr), watch_id, fragment: i + 1 < n, events, ..Default::default() })
        .collect()
}
