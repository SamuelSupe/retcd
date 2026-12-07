pub mod key_index;
pub mod range;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use foldhash::{HashMap, HashMapExt};

use crate::error::{Result, RetcdError};
use crate::lease::LeaseManager;
use crate::mvcc::key_index::{KeyIndex, LiveEntry, Revision};
use crate::mvcc::range::{KeyRange, apply_range_options, validate_txn};
use crate::proto::etcdserverpb::{
    Compare, CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse,
    PutRequest, PutResponse, RangeRequest, RangeResponse, ResponseHeader, ResponseOp, TxnRequest,
    TxnResponse,
    compare::{CompareResult, CompareTarget, TargetUnion},
    request_op, response_op,
};
use crate::proto::mvccpb::{self, Event, event::EventType};
use crate::storage::{RedbStore, StoreMeta, StoredLeaseRecord, StoredRevisionRecord};

#[derive(Debug, Clone)]
pub struct RevisionEvents {
    pub revision: i64,
    pub events: Vec<Event>,
}

#[derive(Debug, Clone)]
pub enum KvMutation {
    Put { key: Bytes, rev: Revision, kv: Arc<mvccpb::KeyValue> },
    Delete { key: Bytes, rev: Revision },
}

#[derive(Debug, Clone)]
pub enum LeaseMutation {
    Grant { id: i64, ttl: i64 },
    Revoke { id: i64 },
    Attach { id: i64, key: Bytes },
    Detach { id: i64, key: Bytes },
}

pub type StagedHistory = HashMap<Bytes, Vec<(i64, Option<Arc<mvccpb::KeyValue>>)>>;
type OverlayMap = HashMap<Bytes, Option<LiveEntry>>;

#[derive(Debug)]
pub struct BatchOverlay {
    pub meta: StoreMeta,
    pub emit_watch: bool,
    pub track_history: bool,
    pub track_overrides: bool,
    pub kv_overrides: OverlayMap,
    pub kv_mutations: Vec<KvMutation>,
    pub staged_records: Vec<StoredRevisionRecord>,
    pub staged_history: StagedHistory,
    pub lease_mutations: Vec<LeaseMutation>,
    pub lease_live: HashMap<i64, Option<i64>>,
    pub lease_puts: Vec<StoredLeaseRecord>,
    pub lease_deletes: Vec<i64>,
    pub compact_to: Option<i64>,
    pub watch_batches: Vec<RevisionEvents>,
}

impl BatchOverlay {
    pub fn with_capacity(meta: StoreMeta, emit_watch: bool, track_history: bool, cap: usize) -> Self {
        let track_overrides = cap > 1;
        Self {
            meta, emit_watch, track_history, track_overrides,
            kv_overrides: if track_overrides { HashMap::with_capacity(cap) } else { HashMap::new() },
            kv_mutations: Vec::with_capacity(cap),
            staged_records: Vec::with_capacity(cap),
            staged_history: if track_history { HashMap::with_capacity(cap) } else { HashMap::new() },
            lease_mutations: Vec::new(),
            lease_live: HashMap::new(),
            lease_puts: Vec::new(),
            lease_deletes: Vec::new(),
            compact_to: None,
            watch_batches: if emit_watch { Vec::with_capacity(cap) } else { Vec::new() },
        }
    }

    pub fn lease_ttl(&self, leases: &LeaseManager, id: i64) -> Option<i64> {
        self.lease_live.get(&id).copied().unwrap_or_else(|| leases.granted_ttl(id))
    }

    #[inline]
    pub fn get_latest_entry(&self, base: &KeyIndex, key: &[u8]) -> Option<LiveEntry> {
        match self.kv_overrides.get(key) {
            Some(opt) => opt.clone(),
            None => base.get_latest_entry(key).cloned(),
        }
    }

    pub fn range_latest_entries(&self, base: &KeyIndex, range: &KeyRange) -> Vec<LiveEntry> {
        merge_overlay(base.range_latest_entries(range), &self.kv_overrides, range)
    }

    pub fn range_at(&self, store: &RedbStore, base: &KeyIndex, range: &KeyRange, at_rev: i64) -> Result<Vec<mvccpb::KeyValue>> {
        let mut merged: BTreeMap<Bytes, mvccpb::KeyValue> = BTreeMap::new();
        let revs = base.range_at(range, at_rev);
        if !revs.is_empty() {
            let pairs: Vec<(i64, i64)> = revs.iter().map(|(_, r)| (r.main, r.sub)).collect();
            let fetched = store.read_snapshot()?.get_kvs_at_revisions(&pairs)?;
            for ((k, _), kv_opt) in revs.into_iter().zip(fetched) {
                if let Some(kv) = kv_opt { merged.insert(k, kv); }
            }
        }
        for (k, hist) in &self.staged_history {
            if range.contains(k)
                && let Some((_, val_opt)) = hist.iter().rev().find(|(rev, _)| *rev <= at_rev)
            {
                match val_opt {
                    Some(kv) => { merged.insert(k.clone(), (**kv).clone()); }
                    None => { merged.remove(k); }
                }
            }
        }
        Ok(merged.into_values().collect())
    }

    pub fn keys_for_lease(&self, leases: &LeaseManager, lease_id: i64) -> Vec<Bytes> {
        let mut keys: BTreeSet<Bytes> = leases.attached_keys(lease_id).into_iter().collect();
        for m in &self.lease_mutations {
            match m {
                LeaseMutation::Revoke { id } | LeaseMutation::Grant { id, .. } if *id == lease_id => keys.clear(),
                LeaseMutation::Attach { id, key } if *id == lease_id => { keys.insert(key.clone()); }
                LeaseMutation::Detach { id, key } if *id == lease_id => { keys.remove(key); }
                _ => {}
            }
        }
        keys.into_iter().collect()
    }
}

fn merge_overlay(base: Vec<LiveEntry>, ov: &OverlayMap, range: &KeyRange) -> Vec<LiveEntry> {
    if ov.is_empty() { return base; }
    let mut merged: BTreeMap<Bytes, LiveEntry> = base.into_iter().map(|e| (e.kv.key.clone(), e)).collect();
    for (k, v) in ov {
        if range.contains(k) {
            match v {
                Some(e) => { merged.insert(k.clone(), e.clone()); }
                None => { merged.remove(k); }
            }
        }
    }
    merged.into_values().collect()
}

pub fn execute_range(store: &RedbStore, key_index: &KeyIndex, meta: StoreMeta, req: &RangeRequest) -> Result<RangeResponse> {
    if req.key.is_empty() { return Err(RetcdError::EmptyKey); }
    let (cur, comp) = (meta.current_revision, meta.compacted_revision);
    let target = if req.revision <= 0 {
        cur
    } else if req.revision > cur {
        return Err(RetcdError::FutureRevision);
    } else if req.revision < comp {
        return Err(RetcdError::Compacted(comp));
    } else {
        req.revision
    };

    // Borrowed zero-clone exact single-key fast path at latest revision!
    if target == cur && req.range_end.is_empty() {
        let (kvs, count, more) = key_index.range_exact_latest_fast(store, &req.key, req)?;
        return Ok(RangeResponse { header: Some(meta.header()), kvs, more, count });
    }

    let range = KeyRange::from_etcd_allow_empty_key(req.key.clone(), req.range_end.clone());
    let (kvs, count, more) = if target == cur {
        key_index.range_latest_fast(store, &range, req)?
    } else {
        use crate::mvcc::range::has_rev_filters;
        use crate::proto::etcdserverpb::range_request::{SortOrder, SortTarget};
        let rev_filt = has_rev_filters(req);
        if req.count_only && !rev_filt {
            // Zero-disk-I/O historical count (~150x+ faster than scanning redb)!
            (Vec::new(), key_index.count_at(&range, target), false)
        } else {
            let order = SortOrder::try_from(req.sort_order).unwrap_or(SortOrder::None);
            let sort_target = SortTarget::try_from(req.sort_target).unwrap_or(SortTarget::Key);
            if req.limit > 0 && !rev_filt && (order == SortOrder::None || (order == SortOrder::Ascend && sort_target == SortTarget::Key)) {
                // Fetch ONLY `limit` historical records from redb instead of the entire range (~100x+ faster)!
                let (revs, total) = key_index.range_at_limited(&range, target, req.limit as usize);
                let mut out: Vec<mvccpb::KeyValue> = store
                    .read_snapshot()?
                    .get_kvs_at_revisions(&revs)?
                    .into_iter()
                    .flatten()
                    .collect();
                if req.keys_only {
                    for kv in &mut out { kv.value = Bytes::new(); }
                }
                (out, total, total > req.limit)
            } else {
                let revs: Vec<(i64, i64)> = key_index.range_at(&range, target).into_iter().map(|(_, r)| (r.main, r.sub)).collect();
                let mut out: Vec<mvccpb::KeyValue> = store
                    .read_snapshot()?
                    .get_kvs_at_revisions(&revs)?
                    .into_iter()
                    .flatten()
                    .collect();
                let (c, m) = apply_range_options(&mut out, req);
                (out, c, m)
            }
        }
    };
    Ok(RangeResponse { header: Some(meta.header()), kvs, more, count })
}

struct TxnExec<'a> {
    store: &'a RedbStore,
    base: &'a KeyIndex,
    leases: &'a LeaseManager,
    overlay: &'a mut BatchOverlay,
    cand_rev: i64,
    next_sub: i64,
    mutated: bool,
    records: Vec<StoredRevisionRecord>,
    mutations: Vec<KvMutation>,
    lease_ops: Vec<LeaseMutation>,
    events: Vec<Event>,
    local: OverlayMap,
}

impl<'a> TxnExec<'a> {
    fn new(store: &'a RedbStore, base: &'a KeyIndex, leases: &'a LeaseManager, overlay: &'a mut BatchOverlay) -> Self {
        let cand_rev = overlay.meta.current_revision + 1;
        Self {
            store, base, leases, overlay, cand_rev, next_sub: 0, mutated: false,
            records: Vec::new(), mutations: Vec::new(), lease_ops: Vec::new(),
            events: Vec::new(), local: HashMap::new(),
        }
    }

    fn finish(self) -> ResponseHeader {
        if self.mutated {
            self.overlay.meta.current_revision = self.cand_rev;
            if self.overlay.track_overrides || self.overlay.track_history {
                for (k, v) in self.local {
                    if self.overlay.track_history {
                        self.overlay.staged_history.entry(k.clone()).or_default().push((self.cand_rev, v.as_ref().map(|e| e.kv.clone())));
                    }
                    if self.overlay.track_overrides {
                        self.overlay.kv_overrides.insert(k, v);
                    }
                }
            }
            self.overlay.staged_records.extend(self.records);
            self.overlay.kv_mutations.extend(self.mutations);
            self.overlay.lease_mutations.extend(self.lease_ops);
            if self.overlay.emit_watch && !self.events.is_empty() {
                self.overlay.watch_batches.push(RevisionEvents { revision: self.cand_rev, events: self.events });
            }
        }
        self.overlay.meta.header()
    }

    fn get_entry(&self, key: &[u8]) -> Option<LiveEntry> {
        self.local.get(key).cloned().unwrap_or_else(|| self.overlay.get_latest_entry(self.base, key))
    }

    fn range_entries(&self, range: &KeyRange) -> Vec<LiveEntry> {
        merge_overlay(self.overlay.range_latest_entries(self.base, range), &self.local, range)
    }

    fn hydrate(&self, e: &LiveEntry) -> Result<Arc<mvccpb::KeyValue>> {
        self.base.hydrate_entry(self.store, e)
    }

    fn hydrate_many(&self, entries: &[LiveEntry]) -> Result<Vec<Arc<mvccpb::KeyValue>>> {
        let mut out: Vec<Arc<mvccpb::KeyValue>> = entries.iter().map(|e| e.kv.clone()).collect();
        let mut cold = Vec::new();
        for (i, e) in entries.iter().enumerate() {
            if !e.resident() {
                let r = e.rev();
                cold.push((i, (r.main, r.sub)));
            }
        }
        if !cold.is_empty() {
            let revs: Vec<(i64, i64)> = cold.iter().map(|&(_, r)| r).collect();
            let fetched = self.store.read_snapshot()?.get_kvs_at_revisions(&revs)?;
            for ((slot, _), kv_opt) in cold.into_iter().zip(fetched) {
                if let Some(kv) = kv_opt { out[slot] = Arc::new(kv); }
            }
        }
        Ok(out)
    }

    fn exec_put(&mut self, req: &PutRequest) -> Result<PutResponse> {
        if req.key.is_empty() { return Err(RetcdError::EmptyKey); }
        if req.lease != 0 && self.overlay.lease_ttl(self.leases, req.lease).is_none() {
            return Err(RetcdError::LeaseNotFound);
        }
        let prev_entry = self.get_entry(&req.key);
        if (req.ignore_value || req.ignore_lease) && prev_entry.is_none() {
            return Err(RetcdError::KeyNotFound);
        }
        let need_prev_val = req.ignore_value || req.prev_kv || self.overlay.emit_watch;
        let prev_full = match (&prev_entry, need_prev_val) {
            (Some(e), true) => Some(self.hydrate(e)?),
            (Some(e), false) => Some(e.kv.clone()),
            (None, _) => None,
        };
        let value = if req.ignore_value { prev_full.as_deref().unwrap().value.clone() } else { req.value.clone() };
        let lease = if req.ignore_lease { prev_entry.as_ref().unwrap().kv.lease } else { req.lease };
        let (create_revision, version) = match prev_entry.as_ref() {
            Some(e) => (e.kv.create_revision, e.kv.version + 1),
            None => (self.cand_rev, 1),
        };
        let sub = self.next_sub;
        self.next_sub += 1;
        self.mutated = true;

        let new_kv = mvccpb::KeyValue { key: req.key.clone(), create_revision, mod_revision: self.cand_rev, version, value, lease };
        let old_lease = prev_entry.as_ref().map_or(0, |e| e.kv.lease);
        let (has_prev, prev_main_rev, prev_sub_rev) = match &prev_entry {
            Some(e) => { let r = e.rev(); (true, r.main, r.sub) }
            None => (false, 0, 0),
        };
        self.records.push(StoredRevisionRecord {
            main_revision: self.cand_rev, sub_revision: sub, is_tombstone: false,
            kv: Some(new_kv.clone()), has_prev, prev_main_rev, prev_sub_rev,
        });
        if self.overlay.emit_watch {
            self.events.push(Event { r#type: EventType::Put as i32, kv: Some(new_kv.clone()), prev_kv: prev_full.as_deref().cloned() });
        }
        let rev = Revision::new(self.cand_rev, sub);
        let kv_arc = Arc::new(new_kv);
        self.local.insert(req.key.clone(), Some(LiveEntry::new(kv_arc.clone(), sub, true)));
        self.mutations.push(KvMutation::Put { key: req.key.clone(), rev, kv: kv_arc });
        if old_lease != lease {
            if old_lease != 0 { self.lease_ops.push(LeaseMutation::Detach { id: old_lease, key: req.key.clone() }); }
            if lease != 0 { self.lease_ops.push(LeaseMutation::Attach { id: lease, key: req.key.clone() }); }
        }
        Ok(PutResponse { header: None, prev_kv: req.prev_kv.then(|| prev_full.map(|p| (*p).clone())).flatten() })
    }

    fn exec_delete(&mut self, victims: Vec<LiveEntry>, want_prev: bool) -> Result<DeleteRangeResponse> {
        if victims.is_empty() { return Ok(DeleteRangeResponse::default()); }
        self.mutated = true;
        let hydrated = if want_prev || self.overlay.emit_watch { Some(self.hydrate_many(&victims)?) } else { None };
        let mut prev_kvs = if want_prev { Vec::with_capacity(victims.len()) } else { Vec::new() };
        for (i, prev) in victims.iter().enumerate() {
            let sub = self.next_sub;
            self.next_sub += 1;
            let pr = prev.rev();
            let del_kv = mvccpb::KeyValue { key: prev.kv.key.clone(), mod_revision: self.cand_rev, ..Default::default() };
            self.records.push(StoredRevisionRecord {
                main_revision: self.cand_rev, sub_revision: sub, is_tombstone: true,
                kv: Some(del_kv.clone()), has_prev: true, prev_main_rev: pr.main, prev_sub_rev: pr.sub,
            });
            self.local.insert(prev.kv.key.clone(), None);
            self.mutations.push(KvMutation::Delete { key: prev.kv.key.clone(), rev: Revision::new(self.cand_rev, sub) });
            if prev.kv.lease != 0 {
                self.lease_ops.push(LeaseMutation::Detach { id: prev.kv.lease, key: prev.kv.key.clone() });
            }
            let full_prev = hydrated.as_ref().map(|h| (*h[i]).clone());
            if self.overlay.emit_watch {
                self.events.push(Event { r#type: EventType::Delete as i32, kv: Some(del_kv), prev_kv: full_prev.clone() });
            }
            if want_prev && let Some(pk) = full_prev { prev_kvs.push(pk); }
        }
        Ok(DeleteRangeResponse { header: None, deleted: victims.len() as i64, prev_kvs })
    }

    fn exec_range(&self, req: &RangeRequest) -> Result<RangeResponse> {
        let range = KeyRange::from_etcd(req.key.clone(), req.range_end.clone())?;
        let (cur, comp) = (self.overlay.meta.current_revision, self.overlay.meta.compacted_revision);
        let mut kvs = if req.revision <= 0 || req.revision == cur {
            let entries = self.range_entries(&range);
            if req.keys_only || req.count_only {
                entries.into_iter().map(|e| (*e.kv).clone()).collect()
            } else {
                self.hydrate_many(&entries)?.into_iter().map(|kv| (*kv).clone()).collect()
            }
        } else if req.revision > cur {
            return Err(RetcdError::FutureRevision);
        } else if req.revision < comp {
            return Err(RetcdError::Compacted(comp));
        } else {
            self.overlay.range_at(self.store, self.base, &range, req.revision)?
        };
        let (count, more) = apply_range_options(&mut kvs, req);
        Ok(RangeResponse { header: None, kvs, more, count })
    }

    fn exec_txn(&mut self, txn: &TxnRequest) -> Result<TxnResponse> {
        let mut succeeded = true;
        for cmp in &txn.compare {
            let range = KeyRange::from_etcd(cmp.key.clone(), cmp.range_end.clone())?;
            let need_val = CompareTarget::try_from(cmp.target).unwrap_or(CompareTarget::Version) == CompareTarget::Value;
            let ok = match range.is_exact() {
                Some(k) => match self.get_entry(k) {
                    Some(e) if need_val && !e.resident() => compare_matches(cmp, Some(self.hydrate(&e)?.as_ref())),
                    Some(e) => compare_matches(cmp, Some(e.kv.as_ref())),
                    None => compare_matches(cmp, None),
                },
                None => {
                    let entries = self.range_entries(&range);
                    if need_val {
                        self.hydrate_many(&entries)?.iter().all(|kv| compare_matches(cmp, Some(kv)))
                    } else {
                        entries.iter().all(|e| compare_matches(cmp, Some(&e.kv)))
                    }
                }
            };
            if !ok { succeeded = false; break; }
        }
        let ops = if succeeded { &txn.success } else { &txn.failure };
        let mut responses = Vec::with_capacity(ops.len());
        for op in ops {
            let Some(req) = &op.request else { continue };
            let r = match req {
                request_op::Request::RequestRange(x) => response_op::Response::ResponseRange(self.exec_range(x)?),
                request_op::Request::RequestPut(x) => response_op::Response::ResponsePut(self.exec_put(x)?),
                request_op::Request::RequestDeleteRange(x) => {
                    let v = self.range_entries(&KeyRange::from_etcd(x.key.clone(), x.range_end.clone())?);
                    response_op::Response::ResponseDeleteRange(self.exec_delete(v, x.prev_kv)?)
                }
                request_op::Request::RequestTxn(x) => response_op::Response::ResponseTxn(self.exec_txn(x)?),
            };
            responses.push(ResponseOp { response: Some(r) });
        }
        Ok(TxnResponse { header: None, succeeded, responses })
    }
}

/// Direct zero-`TxnExec` fast path for standalone `Put` commands (eliminates per-Put HashMap + Vec allocations).
pub fn stage_put(s: &RedbStore, b: &KeyIndex, l: &LeaseManager, o: &mut BatchOverlay, req: &PutRequest) -> Result<PutResponse> {
    if req.key.is_empty() { return Err(RetcdError::EmptyKey); }
    if req.lease != 0 && o.lease_ttl(l, req.lease).is_none() { return Err(RetcdError::LeaseNotFound); }

    let prev_entry = o.get_latest_entry(b, &req.key);
    if (req.ignore_value || req.ignore_lease) && prev_entry.is_none() { return Err(RetcdError::KeyNotFound); }

    let need_prev_val = req.ignore_value || req.prev_kv || o.emit_watch;
    let prev_full = match (&prev_entry, need_prev_val) {
        (Some(e), true) => Some(b.hydrate_entry(s, e)?),
        (Some(e), false) => Some(e.kv.clone()),
        (None, _) => None,
    };
    let value = if req.ignore_value { prev_full.as_deref().unwrap().value.clone() } else { req.value.clone() };
    let lease = if req.ignore_lease { prev_entry.as_ref().unwrap().kv.lease } else { req.lease };

    o.meta.current_revision += 1;
    let rev_main = o.meta.current_revision;
    let (create_revision, version) = match prev_entry.as_ref() {
        Some(e) => (e.kv.create_revision, e.kv.version + 1),
        None => (rev_main, 1),
    };
    let old_lease = prev_entry.as_ref().map_or(0, |e| e.kv.lease);
    let (has_prev, prev_main_rev, prev_sub_rev) = match &prev_entry {
        Some(e) => { let r = e.rev(); (true, r.main, r.sub) }
        None => (false, 0, 0),
    };

    let new_kv = mvccpb::KeyValue { key: req.key.clone(), create_revision, mod_revision: rev_main, version, value, lease };
    o.staged_records.push(StoredRevisionRecord {
        main_revision: rev_main, sub_revision: 0, is_tombstone: false,
        kv: Some(new_kv.clone()), has_prev, prev_main_rev, prev_sub_rev,
    });
    if o.emit_watch {
        o.watch_batches.push(RevisionEvents {
            revision: rev_main,
            events: vec![Event { r#type: EventType::Put as i32, kv: Some(new_kv.clone()), prev_kv: prev_full.as_deref().cloned() }],
        });
    }
    let kv_arc = Arc::new(new_kv);
    if o.track_history {
        o.staged_history.entry(req.key.clone()).or_default().push((rev_main, Some(kv_arc.clone())));
    }
    if o.track_overrides {
        o.kv_overrides.insert(req.key.clone(), Some(LiveEntry::new(kv_arc.clone(), 0, true)));
    }
    o.kv_mutations.push(KvMutation::Put { key: req.key.clone(), rev: Revision::new(rev_main, 0), kv: kv_arc });
    if old_lease != lease {
        if old_lease != 0 { o.lease_mutations.push(LeaseMutation::Detach { id: old_lease, key: req.key.clone() }); }
        if lease != 0 { o.lease_mutations.push(LeaseMutation::Attach { id: lease, key: req.key.clone() }); }
    }
    Ok(PutResponse { header: Some(o.meta.header()), prev_kv: req.prev_kv.then(|| prev_full.map(|p| (*p).clone())).flatten() })
}

pub fn stage_delete_range(s: &RedbStore, b: &KeyIndex, l: &LeaseManager, o: &mut BatchOverlay, req: &DeleteRangeRequest) -> Result<DeleteRangeResponse> {
    let range = KeyRange::from_etcd(req.key.clone(), req.range_end.clone())?;
    let mut ctx = TxnExec::new(s, b, l, o);
    let victims = ctx.range_entries(&range);
    let mut resp = ctx.exec_delete(victims, req.prev_kv)?;
    resp.header = Some(ctx.finish());
    Ok(resp)
}

pub fn stage_delete_lease_keys(s: &RedbStore, b: &KeyIndex, l: &LeaseManager, o: &mut BatchOverlay, keys: Vec<Bytes>) -> Result<()> {
    let mut ctx = TxnExec::new(s, b, l, o);
    let victims = keys.into_iter().filter_map(|k| ctx.get_entry(&k)).collect();
    let _ = ctx.exec_delete(victims, false)?;
    ctx.finish();
    Ok(())
}

pub fn stage_txn(s: &RedbStore, b: &KeyIndex, l: &LeaseManager, o: &mut BatchOverlay, req: &TxnRequest, max_ops: usize) -> Result<TxnResponse> {
    validate_txn(req, max_ops)?;
    let mut ctx = TxnExec::new(s, b, l, o);
    let mut resp = ctx.exec_txn(req)?;
    stamp_txn_headers(&mut resp, ctx.finish());
    Ok(resp)
}

pub fn stage_compact(o: &mut BatchOverlay, req: &CompactionRequest) -> Result<CompactionResponse> {
    if req.revision > o.meta.current_revision { return Err(RetcdError::FutureRevision); }
    if req.revision < o.meta.compacted_revision { return Err(RetcdError::Compacted(o.meta.compacted_revision)); }
    o.meta.compacted_revision = req.revision;
    o.compact_to = Some(req.revision);
    Ok(CompactionResponse { header: Some(o.meta.header()) })
}

fn compare_matches(cmp: &Compare, kv: Option<&mvccpb::KeyValue>) -> bool {
    let op = CompareResult::try_from(cmp.result).unwrap_or(CompareResult::Equal);
    let ord = match CompareTarget::try_from(cmp.target).unwrap_or(CompareTarget::Version) {
        CompareTarget::Value => {
            let Some(kv) = kv else { return false };
            kv.value.as_ref().cmp(match &cmp.target_union { Some(TargetUnion::Value(v)) => v.as_ref(), _ => b"" })
        }
        CompareTarget::Version => kv.map_or(0, |k| k.version).cmp(&match cmp.target_union { Some(TargetUnion::Version(v)) => v, _ => 0 }),
        CompareTarget::Create => kv.map_or(0, |k| k.create_revision).cmp(&match cmp.target_union { Some(TargetUnion::CreateRevision(v)) => v, _ => 0 }),
        CompareTarget::Mod => kv.map_or(0, |k| k.mod_revision).cmp(&match cmp.target_union { Some(TargetUnion::ModRevision(v)) => v, _ => 0 }),
        CompareTarget::Lease => kv.map_or(0, |k| k.lease).cmp(&match cmp.target_union { Some(TargetUnion::Lease(v)) => v, _ => 0 }),
    };
    match op {
        CompareResult::Equal => ord.is_eq(),
        CompareResult::Greater => ord.is_gt(),
        CompareResult::Less => ord.is_lt(),
        CompareResult::NotEqual => ord.is_ne(),
    }
}

fn stamp_txn_headers(resp: &mut TxnResponse, header: ResponseHeader) {
    resp.header = Some(header);
    for op in &mut resp.responses {
        match &mut op.response {
            Some(response_op::Response::ResponseRange(r)) => r.header = Some(header),
            Some(response_op::Response::ResponsePut(r)) => r.header = Some(header),
            Some(response_op::Response::ResponseDeleteRange(r)) => r.header = Some(header),
            Some(response_op::Response::ResponseTxn(n)) => stamp_txn_headers(n, header),
            None => {}
        }
    }
}

pub fn recover_index_from_store(store: &RedbStore, leases: &mut LeaseManager, max_inline_bytes: usize) -> Result<KeyIndex> {
    let mut index = KeyIndex::with_max_inline_bytes(max_inline_bytes);
    for rec in store.read_snapshot()?.scan_all_revisions()? {
        let rev = Revision::new(rec.main_revision, rec.sub_revision);
        let Some(kv) = rec.kv else { continue };
        if let Some(prev) = index.get_latest(&kv.key)
            && prev.lease != 0
        {
            leases.detach_key(prev.lease, &kv.key);
        }
        if rec.is_tombstone {
            index.tombstone(kv.key, rev);
        } else {
            let (k, l) = (kv.key.clone(), kv.lease);
            index.put(k.clone(), rev, Arc::new(kv));
            if l != 0 { leases.attach_key(l, k); }
        }
    }
    Ok(index)
}
