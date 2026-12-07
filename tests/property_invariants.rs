use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use proptest::prelude::*;
use retcd::consensus::{ApplyResult, Command, LogEntry, RetcdStateMachine};
use retcd::error::RetcdError;
use retcd::metrics::RetcdMetrics;
use retcd::mvcc::range::validate_txn;
use retcd::proto::etcdserverpb::{
    Compare, CompactionRequest, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp,
    TxnRequest, WatchCreateRequest,
    compare::{CompareResult, CompareTarget, TargetUnion},
    request_op, response_op,
};
use retcd::proto::mvccpb;
use retcd::storage::RedbStore;
use retcd::ServerConfig;
use tempfile::TempDir;

/// Pure in-memory sequential reference oracle for ETCD v3 MVCC + Lease semantics.
#[derive(Default, Clone)]
struct ModelOracle {
    current_rev: i64,
    compacted_rev: i64,
    /// Full keyspace snapshot at every main revision `rev -> (key -> KeyValue)`.
    snapshots: BTreeMap<i64, BTreeMap<Vec<u8>, mvccpb::KeyValue>>,
    /// Active leases: `lease_id -> attached_keys`.
    leases: BTreeMap<i64, BTreeSet<Vec<u8>>>,
}

impl ModelOracle {
    fn new() -> Self {
        let mut snapshots = BTreeMap::new();
        snapshots.insert(1, BTreeMap::new());
        Self {
            current_rev: 1,
            compacted_rev: 0,
            snapshots,
            leases: BTreeMap::new(),
        }
    }

    fn live(&self) -> &BTreeMap<Vec<u8>, mvccpb::KeyValue> {
        self.snapshots.get(&self.current_rev).unwrap()
    }

    fn apply_put(&mut self, key: Vec<u8>, val: Vec<u8>, lease: i64) -> Result<(), RetcdError> {
        if lease != 0 && !self.leases.contains_key(&lease) {
            return Err(RetcdError::LeaseNotFound);
        }
        let mut next = self.live().clone();
        let new_rev = self.current_rev + 1;
        let prev = next.get(&key).cloned();
        let (create_rev, ver) = match &prev {
            Some(p) => (p.create_revision, p.version + 1),
            None => (new_rev, 1),
        };
        if let Some(p) = &prev
            && p.lease != 0
            && p.lease != lease
            && let Some(set) = self.leases.get_mut(&p.lease)
        {
            set.remove(&key);
        }
        if lease != 0
            && let Some(set) = self.leases.get_mut(&lease)
        {
            set.insert(key.clone());
        }
        next.insert(
            key.clone(),
            mvccpb::KeyValue {
                key: Bytes::from(key),
                create_revision: create_rev,
                mod_revision: new_rev,
                version: ver,
                value: Bytes::from(val),
                lease,
            },
        );
        self.current_rev = new_rev;
        self.snapshots.insert(new_rev, next);
        Ok(())
    }

    fn apply_delete(&mut self, key: &[u8]) {
        if !self.live().contains_key(key) {
            return;
        }
        let mut next = self.live().clone();
        let removed = next.remove(key).unwrap();
        if removed.lease != 0
            && let Some(set) = self.leases.get_mut(&removed.lease)
        {
            set.remove(key);
        }
        self.current_rev += 1;
        self.snapshots.insert(self.current_rev, next);
    }

    fn apply_lease_grant(&mut self, id: i64) -> Result<(), RetcdError> {
        if self.leases.contains_key(&id) {
            return Err(RetcdError::LeaseAlreadyExists);
        }
        self.leases.insert(id, BTreeSet::new());
        Ok(())
    }

    fn apply_lease_revoke(&mut self, id: i64) -> Result<(), RetcdError> {
        let Some(keys) = self.leases.remove(&id) else {
            return Err(RetcdError::LeaseNotFound);
        };
        let mut next = self.live().clone();
        let mut deleted_any = false;
        for k in keys {
            if next.remove(&k).is_some() {
                deleted_any = true;
            }
        }
        if deleted_any {
            self.current_rev += 1;
            self.snapshots.insert(self.current_rev, next);
        }
        Ok(())
    }

    fn apply_compact(&mut self, rev: i64) -> Result<(), RetcdError> {
        if rev > self.current_rev {
            return Err(RetcdError::FutureRevision);
        }
        if rev < self.compacted_rev {
            return Err(RetcdError::Compacted(self.compacted_rev));
        }
        self.compacted_rev = rev;
        Ok(())
    }
}

fn open_sm(dir: &TempDir) -> Arc<RetcdStateMachine> {
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        ..ServerConfig::default()
    };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap()
}

fn assert_sm_matches_oracle(sm: &RetcdStateMachine, oracle: &ModelOracle) {
    assert_eq!(sm.meta().current_revision, oracle.current_rev);
    assert_eq!(sm.meta().compacted_revision, oracle.compacted_rev);

    // Check every revision from 1..=current_rev + 1
    for rev in 1..=(oracle.current_rev + 1) {
        let req = RangeRequest {
            key: Bytes::from_static(b"\0"),
            range_end: Bytes::from_static(b"\0"),
            revision: rev,
            ..Default::default()
        };
        let res = sm.range(&req);
        if rev > oracle.current_rev {
            assert!(matches!(res, Err(RetcdError::FutureRevision)));
        } else if rev < oracle.compacted_rev {
            assert!(matches!(res, Err(RetcdError::Compacted(_))));
        } else {
            let got = res.expect("valid revision range");
            let expected: Vec<mvccpb::KeyValue> = oracle.snapshots[&rev].values().cloned().collect();
            assert_eq!(got.kvs, expected, "mismatch at revision {rev}");
            assert_eq!(got.count, expected.len() as i64);
        }
    }

    // Check active leases and attached keys
    let got_leases: Vec<i64> = sm.lease_leases().leases.into_iter().map(|l| l.id).collect();
    let exp_leases: Vec<i64> = oracle.leases.keys().copied().collect();
    assert_eq!(got_leases, exp_leases);
    for (&lid, exp_keys) in &oracle.leases {
        let ttl = sm.lease_time_to_live(lid, true);
        let got_keys: BTreeSet<Vec<u8>> = ttl.keys.into_iter().map(|b| b.to_vec()).collect();
        assert_eq!(&got_keys, exp_keys, "lease {lid} attached keys mismatch");
    }
}

#[derive(Debug, Clone)]
enum LeaseBatchOp {
    Grant(i64),
    Revoke(i64),
    Put { key: u8, val: u8, lease: i64 },
    Delete(u8),
}

fn arb_lease_op() -> impl Strategy<Value = LeaseBatchOp> {
    prop_oneof![
        (1i64..=3).prop_map(LeaseBatchOp::Grant),
        (1i64..=3).prop_map(LeaseBatchOp::Revoke),
        (0u8..=3, any::<u8>(), 0i64..=3)
            .prop_map(|(key, val, lease)| LeaseBatchOp::Put { key, val, lease }),
        (0u8..=3).prop_map(LeaseBatchOp::Delete),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(40))]

    /// Property test for BUG #1: arbitrary Grant/Put/Revoke/Re-Grant sequences inside ONE
    /// Group Commit batch must match sequential ModelOracle in RAM, on disk, and after restart.
    #[test]
    fn prop_bug1_ordered_lease_mutations_in_single_batch(
        batch1 in prop::collection::vec(arb_lease_op(), 1..15),
        batch2 in prop::collection::vec(arb_lease_op(), 1..15),
    ) {
        let dir = TempDir::new().unwrap();
        let sm = open_sm(&dir);
        let mut oracle = ModelOracle::new();
        let mut idx = 0u64;

        for ops in [batch1, batch2] {
            let mut entries = Vec::new();
            let mut expected_ok = Vec::new();
            for op in ops {
                idx += 1;
                let (cmd, ok) = match op {
                    LeaseBatchOp::Grant(id) => (
                        Command::LeaseGrant { id, ttl: 60 },
                        oracle.apply_lease_grant(id).is_ok(),
                    ),
                    LeaseBatchOp::Revoke(id) => (
                        Command::LeaseRevoke { id },
                        oracle.apply_lease_revoke(id).is_ok(),
                    ),
                    LeaseBatchOp::Put { key, val, lease } => {
                        let k = vec![b'k', key];
                        let v = vec![val];
                        let ok = oracle.apply_put(k.clone(), v.clone(), lease).is_ok();
                        (
                            Command::Put(PutRequest {
                                key: Bytes::from(k),
                                value: Bytes::from(v),
                                lease,
                                ..Default::default()
                            }),
                            ok,
                        )
                    }
                    LeaseBatchOp::Delete(key) => {
                        let k = vec![b'k', key];
                        oracle.apply_delete(&k);
                        (
                            Command::DeleteRange(DeleteRangeRequest {
                                key: Bytes::from(k),
                                ..Default::default()
                            }),
                            true,
                        )
                    }
                };
                entries.push(LogEntry { index: idx, term: 1, command: cmd });
                expected_ok.push(ok);
            }

            let results = sm.apply_batch(&entries);
            for (r, exp) in results.iter().zip(expected_ok) {
                prop_assert_eq!(r.is_ok(), exp);
            }
            assert_sm_matches_oracle(&sm, &oracle);
        }

        // Full restart recovery must ALSO match oracle!
        drop(sm);
        let recovered = open_sm(&dir);
        assert_sm_matches_oracle(&recovered, &oracle);
    }

    /// Property test for BUG #2: intra-batch historical Txn Range(revision = r) must observe
    /// earlier uncommitted mutations from the SAME batch linearizably.
    #[test]
    fn prop_bug2_intra_batch_historical_txn_range(
        vals in prop::collection::vec(any::<u8>(), 2..8),
        query_step in 0usize..8,
    ) {
        let dir = TempDir::new().unwrap();
        let sm = open_sm(&dir);
        let mut entries = Vec::new();
        for (i, &v) in vals.iter().enumerate() {
            entries.push(LogEntry {
                index: (i + 1) as u64,
                term: 1,
                command: Command::Put(PutRequest {
                    key: Bytes::from_static(b"hot"),
                    value: Bytes::from(vec![v]),
                    ..Default::default()
                }),
            });
        }
        let target_idx = query_step % vals.len();
        let target_rev = 2 + target_idx as i64; // initial rev is 1, first put is rev 2
        entries.push(LogEntry {
            index: (vals.len() + 1) as u64,
            term: 1,
            command: Command::Txn(TxnRequest {
                compare: vec![],
                success: vec![RequestOp {
                    request: Some(request_op::Request::RequestRange(RangeRequest {
                        key: Bytes::from_static(b"hot"),
                        revision: target_rev,
                        ..Default::default()
                    })),
                }],
                failure: vec![],
            }),
        });

        let results = sm.apply_batch(&entries);
        let txn_res = results.last().unwrap().as_ref().expect("txn ok");
        match txn_res {
            ApplyResult::Txn(tr) => match &tr.responses[0].response {
                Some(response_op::Response::ResponseRange(rr)) => {
                    prop_assert_eq!(rr.kvs.len(), 1);
                    prop_assert_eq!(rr.kvs[0].value.as_ref(), &[vals[target_idx]]);
                    prop_assert_eq!(rr.kvs[0].mod_revision, target_rev);
                }
                other => prop_assert!(false, "unexpected op response: {:?}", other),
            },
            other => prop_assert!(false, "unexpected apply result: {:?}", other),
        }
    }

    /// Property test for BUG #3: nested Txn checkIntervals rejects cross-level write overlaps.
    #[test]
    fn prop_bug3_nested_txn_cross_level_intervals(
        k_outer in 0u8..4,
        k_inner in 0u8..4,
        inner_in_failure in any::<bool>(),
    ) {
        let mk_put = |k: u8| RequestOp {
            request: Some(request_op::Request::RequestPut(PutRequest {
                key: Bytes::from(vec![b'k', k]),
                ..Default::default()
            })),
        };
        let inner = if inner_in_failure {
            TxnRequest { failure: vec![mk_put(k_inner)], ..Default::default() }
        } else {
            TxnRequest { success: vec![mk_put(k_inner)], ..Default::default() }
        };
        let outer = TxnRequest {
            success: vec![
                mk_put(k_outer),
                RequestOp { request: Some(request_op::Request::RequestTxn(inner)) },
            ],
            ..Default::default()
        };
        let res = validate_txn(&outer, 128);
        if k_outer == k_inner {
            prop_assert!(matches!(res, Err(RetcdError::DuplicateKeyInTxn)));
        } else {
            prop_assert!(res.is_ok());
        }
    }

    /// Property test for BUG #4 & BUG #7: MVCC history + Compact + Restart recovery +
    /// ETCD v3 invariant that CompareTarget::Value on a missing key is ALWAYS false.
    #[test]
    fn prop_bug4_and_bug7_mvcc_compact_restart_and_missing_value_compare(
        ops in prop::collection::vec((0u8..4, prop::option::of(any::<u8>())), 1..20),
        compact_ratio in 0usize..100,
    ) {
        let dir = TempDir::new().unwrap();
        let sm = open_sm(&dir);
        let mut oracle = ModelOracle::new();
        let mut idx = 0u64;

        for (k_id, val_opt) in ops {
            idx += 1;
            let key = vec![b'a' + k_id];
            let cmd = match val_opt {
                Some(v) => {
                    oracle.apply_put(key.clone(), vec![v], 0).unwrap();
                    Command::Put(PutRequest {
                        key: Bytes::from(key),
                        value: Bytes::from(vec![v]),
                        ..Default::default()
                    })
                }
                None => {
                    oracle.apply_delete(&key);
                    Command::DeleteRange(DeleteRangeRequest {
                        key: Bytes::from(key),
                        ..Default::default()
                    })
                }
            };
            sm.apply_batch(&[LogEntry { index: idx, term: 1, command: cmd }]);
        }

        // BUG #7 invariant check: Compare(Value(missing_key), EQUAL/NOT_EQUAL, "") MUST be false!
        for op_result in [CompareResult::Equal, CompareResult::NotEqual, CompareResult::Less, CompareResult::Greater] {
            idx += 1;
            let txn = TxnRequest {
                compare: vec![Compare {
                    result: op_result as i32,
                    target: CompareTarget::Value as i32,
                    key: Bytes::from_static(b"__definitely_missing__"),
                    target_union: Some(TargetUnion::Value(Bytes::new())),
                    range_end: Bytes::new(),
                }],
                success: vec![],
                failure: vec![],
            };
            let res = sm.apply_batch(&[LogEntry { index: idx, term: 1, command: Command::Txn(txn) }]);
            match res[0].as_ref().unwrap() {
                ApplyResult::Txn(tr) => prop_assert!(!tr.succeeded, "missing key must NEVER satisfy Value compare"),
                _ => unreachable!(),
            }
        }

        // Compact to a random valid revision <= current_rev
        let compact_rev = 1 + ((oracle.current_rev - 1) * compact_ratio as i64) / 100;
        idx += 1;
        oracle.apply_compact(compact_rev).unwrap();
        let c_res = sm.apply_batch(&[LogEntry {
            index: idx,
            term: 1,
            command: Command::Compact(CompactionRequest { revision: compact_rev, physical: true }),
        }]);
        prop_assert!(c_res[0].is_ok());

        assert_sm_matches_oracle(&sm, &oracle);
        drop(sm);
        let recovered = open_sm(&dir);
        assert_sm_matches_oracle(&recovered, &oracle);
    }

    /// Property test for BUG #8: two independent replicas applying identical deterministic
    /// LeaseGrant + Put + LeaseRevoke logs MUST converge to byte-identical state & hash_kv.
    #[test]
    fn prop_bug8_deterministic_replica_convergence(
        ops in prop::collection::vec(arb_lease_op(), 1..25),
    ) {
        let d1 = TempDir::new().unwrap();
        let d2 = TempDir::new().unwrap();
        let sm1 = open_sm(&d1);
        let sm2 = open_sm(&d2);

        let entries: Vec<LogEntry> = ops
            .into_iter()
            .enumerate()
            .map(|(i, op)| {
                let command = match op {
                    LeaseBatchOp::Grant(id) => Command::LeaseGrant { id, ttl: 60 },
                    LeaseBatchOp::Revoke(id) => Command::LeaseRevoke { id },
                    LeaseBatchOp::Put { key, val, lease } => Command::Put(PutRequest {
                        key: Bytes::from(vec![b'r', key]),
                        value: Bytes::from(vec![val]),
                        lease,
                        ..Default::default()
                    }),
                    LeaseBatchOp::Delete(key) => Command::DeleteRange(DeleteRangeRequest {
                        key: Bytes::from(vec![b'r', key]),
                        ..Default::default()
                    }),
                };
                LogEntry { index: (i + 1) as u64, term: 1, command }
            })
            .collect();

        // Replica 1 applies all in one batch; Replica 2 applies one by one!
        let r1 = sm1.apply_batch(&entries);
        let mut r2 = Vec::new();
        for e in &entries {
            r2.extend(sm2.apply_batch(std::slice::from_ref(e)));
        }

        for (a, b) in r1.iter().zip(r2.iter()) {
            prop_assert_eq!(a.is_ok(), b.is_ok());
        }
        prop_assert_eq!(sm1.meta().current_revision, sm2.meta().current_revision);
        prop_assert_eq!(sm1.store().hash_kv(None).unwrap(), sm2.store().hash_kv(None).unwrap());
    }
}

/// Async property test for BUG #5: atomic multi-fragment delivery with tiny bounded watcher
/// channel (capacity = 2) MUST never duplicate or drop any event during Synced -> Unsynced catch-up.
#[tokio::test]
async fn prop_bug5_watch_atomic_fragment_demotion_no_duplicates_no_gaps() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        watch_fragment_max_bytes: 16 * 1024,
        ..ServerConfig::default()
    };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub = sm.watch_hub().clone();
    let catchup = tokio::spawn(hub.clone().run_catchup_loop(shutdown_rx));

    // Tiny channel capacity = 2 so burst immediately triggers Synced -> Unsynced demotion!
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    hub.create_watcher(
        1,
        0,
        &WatchCreateRequest {
            key: Bytes::from_static(b"/frag/"),
            range_end: Bytes::from_static(b"/frag0"),
            fragment: true,
            ..Default::default()
        },
        tx,
    );
    let created = rx.recv().await.unwrap();
    assert!(created.created);

    // Burst 25 multi-key Txns BEFORE reading from rx, forcing demotion & catch-up replay.
    for i in 0..25u64 {
        let txn = TxnRequest {
            success: (0..4)
                .map(|j| RequestOp {
                    request: Some(request_op::Request::RequestPut(PutRequest {
                        key: Bytes::from(format!("/frag/r{i:02}-k{j}")),
                        value: Bytes::from(vec![b'x'; 6000]),
                        ..Default::default()
                    })),
                })
                .collect(),
            ..Default::default()
        };
        sm.apply_batch(&[LogEntry { index: i + 1, term: 1, command: Command::Txn(txn) }]);
    }

    assert!(
        sm.metrics().snapshot().watcher_demotions >= 1,
        "expected slow watcher demotion to occur"
    );

    // Drain all 100 events (25 revs * 4 keys) and verify ZERO duplicates & ZERO gaps & monotonic revs!
    let mut seen_keys = BTreeSet::new();
    let mut last_rev = 0i64;
    tokio::time::timeout(Duration::from_secs(5), async {
        while seen_keys.len() < 100 {
            let msg = rx.recv().await.expect("watch msg");
            let rev = msg.header.unwrap().revision;
            assert!(rev >= last_rev, "revisions must be monotonic");
            last_rev = rev;
            for ev in msg.events {
                let k = ev.kv.unwrap().key.to_vec();
                assert!(seen_keys.insert(k), "duplicate event detected during catch-up!");
            }
        }
    })
    .await
    .expect("receive all 100 events without gap");

    let _ = shutdown_tx.send(true);
    let _ = catchup.await;
}

/// Async property test for BUG #6: installing a Raft snapshot onto a replica with active Synced
/// watchers MUST deliver all skipped revisions (no silent event drop!).
#[tokio::test]
async fn prop_bug6_watch_continuity_across_raft_snapshot_install() {
    let d_src = TempDir::new().unwrap();
    let d_dst = TempDir::new().unwrap();
    let sm_src = open_sm(&d_src);
    let sm_dst = open_sm(&d_dst);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let dst_hub = sm_dst.watch_hub().clone();
    let catchup = tokio::spawn(dst_hub.clone().run_catchup_loop(shutdown_rx));

    // Register a live synced watcher on destination follower at rev 1
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    dst_hub.create_watcher(
        1,
        0,
        &WatchCreateRequest {
            key: Bytes::from_static(b"/snapw/"),
            range_end: Bytes::from_static(b"/snapw0"),
            ..Default::default()
        },
        tx,
    );
    assert!(rx.recv().await.unwrap().created);

    // Source leader commits 10 keys and builds a snapshot
    for i in 0..10u64 {
        sm_src.apply_batch(&[LogEntry {
            index: i + 1,
            term: 1,
            command: Command::Put(PutRequest {
                key: Bytes::from(format!("/snapw/{i:02}")),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            }),
        }]);
    }
    let snap_path = d_src.path().join("test.snap");
    sm_src.export_snapshot_file(&snap_path).unwrap();

    // Install snapshot directly onto destination follower -> synced watcher MUST receive all 10 keys!
    sm_dst
        .install_snapshot_file(&snap_path, Some(("raft_sm_state_v2", b"")), 10)
        .unwrap();

    let mut seen = BTreeSet::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while seen.len() < 10 {
            let msg = rx.recv().await.expect("watch msg");
            for ev in msg.events {
                seen.insert(ev.kv.unwrap().key.to_vec());
            }
        }
    })
    .await
    .expect("synced watcher on follower must receive all 10 events across snapshot install");
    assert_eq!(seen.len(), 10);

    let _ = shutdown_tx.send(true);
    let _ = catchup.await;
}

/// Property test for BUG #9: TOCTOU race when `apply_batch` samples `has_synced_watchers() == false`,
/// a watcher registers into `synced` before `publish_batches`, and `publish_batches(..., None)` runs.
/// The watcher MUST be demoted to `unsynced` and receive every committed revision with zero gaps.
#[tokio::test]
async fn prop_bug9_watch_toctou_when_events_omitted() {
    for batch_size in [1i64, 3, 7] {
        for start_offset in [0i64, 1, batch_size] {
            let dir = TempDir::new().unwrap();
            let sm = open_sm(&dir);
            let hub = sm.watch_hub().clone();
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let catchup = tokio::spawn(hub.clone().run_catchup_loop(shutdown_rx));

            // 1. Write `batch_size` records directly to redb (revs 2..=1+batch_size) BEFORE publishing,
            // simulating `apply_batch` after `emit_watch == false` and `tx.commit()` but before `publish_batches`.
            let records: Vec<retcd::storage::StoredRevisionRecord> = (0..batch_size)
                .map(|i| {
                    let rev = 2 + i;
                    retcd::storage::StoredRevisionRecord {
                        main_revision: rev,
                        sub_revision: 0,
                        is_tombstone: false,
                        kv: Some(retcd::proto::mvccpb::KeyValue {
                            key: Bytes::from(format!("/race/{i}")),
                            value: Bytes::from_static(b"v"),
                            create_revision: rev,
                            mod_revision: rev,
                            version: 1,
                            lease: 0,
                        }),
                        has_prev: false,
                        prev_main_rev: 0,
                        prev_sub_rev: 0,
                    }
                })
                .collect();
            let mut tx = sm.store().begin_batch_write().unwrap();
            tx.put_revision_records(&records).unwrap();
            let mut m = sm.meta();
            m.current_revision = 1 + batch_size;
            tx.update_meta(&m, None).unwrap();
            tx.commit().unwrap();

            // 2. Register watcher at `start_rev` while hub.current_rev is STILL 1 (so it enters `synced`!).
            let start_rev = if start_offset == 0 { 0 } else { 1 + start_offset };
            let (tx_w, mut rx_w) = tokio::sync::mpsc::channel(64);
            hub.create_watcher(
                1,
                0,
                &WatchCreateRequest {
                    key: Bytes::from_static(b"/race/"),
                    range_end: Bytes::from_static(b"/race0"),
                    start_revision: start_rev,
                    ..Default::default()
                },
                tx_w,
            );
            assert!(rx_w.recv().await.unwrap().created);

            // 3. Publish with `None` (events omitted due to stale `has_synced_watchers() == false`).
            hub.publish_batches(1 + batch_size, 1, None);

            // 4. Watcher MUST receive all revisions >= effective min_rev = max(2, start_rev)!
            let expected_start = if start_rev <= 0 { 2 } else { start_rev };
            let expected_count = (1 + batch_size - expected_start + 1) as usize;
            let mut got = Vec::new();
            tokio::time::timeout(Duration::from_secs(3), async {
                while got.len() < expected_count {
                    let msg = rx_w.recv().await.expect("watch msg");
                    for ev in msg.events {
                        got.push(ev.kv.unwrap().mod_revision);
                    }
                }
            })
            .await
            .expect("TOCTOU watcher must receive all committed revisions via catch-up");

            let expected_revs: Vec<i64> = (expected_start..=1 + batch_size).collect();
            assert_eq!(got, expected_revs);

            let _ = shutdown_tx.send(true);
            let _ = catchup.await;
        }
    }
}

/// Property/invariant test for P0-4 (`max_inline_value_bytes` cold value hydration + `prev_rev` pointer)
/// and P1-5 (incremental chunked background compaction).
#[tokio::test]
async fn prop_cold_values_prev_rev_and_incremental_compaction() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        max_inline_value_bytes: 8, // values > 8 bytes are stripped from RAM and hydrated lazily from redb!
        compaction_batch_size: 2,  // force multi-chunk incremental compaction!
        ..ServerConfig::default()
    };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let catchup = tokio::spawn(sm.watch_hub().clone().run_catchup_loop(shutdown_rx.clone()));
    let comp_worker = tokio::spawn(sm.clone().run_compaction_loop(shutdown_rx));

    // Mix small resident values (<=8B) and large cold values (64B..512B) with overwrites & deletes
    for i in 0..8u64 {
        let val = if i % 2 == 0 {
            format!("s{i}").into_bytes()
        } else {
            format!("cold-large-payload-{i:04}-{}", "X".repeat(120)).into_bytes()
        };
        sm.apply_batch(&[LogEntry {
            index: i * 2 + 1,
            term: 1,
            command: Command::Put(PutRequest {
                key: Bytes::from(format!("/cold/k{i}")),
                value: Bytes::from(val.clone()),
                ..Default::default()
            }),
        }]);
        // Overwrite every key so `prev_rev` pointer is exercised!
        let val2 = format!("updated-cold-payload-{i:04}-{}", "Y".repeat(96)).into_bytes();
        let res = sm.apply_batch(&[LogEntry {
            index: i * 2 + 2,
            term: 1,
            command: Command::Put(PutRequest {
                key: Bytes::from(format!("/cold/k{i}")),
                value: Bytes::from(val2),
                prev_kv: true,
                ..Default::default()
            }),
        }]);
        match res[0].as_ref().unwrap() {
            ApplyResult::Put(pr) => assert_eq!(pr.prev_kv.as_ref().unwrap().value.as_ref(), val.as_slice()),
            _ => panic!("expected Put"),
        }
    }

    // Verify exact, limit, keys_only, count_only, and Value-Compare CAS on cold keys!
    let exact = sm.range(&RangeRequest { key: Bytes::from_static(b"/cold/k1"), ..Default::default() }).unwrap();
    assert!(exact.kvs[0].value.starts_with(b"updated-cold-payload-0001-"));

    let lim = sm.range(&RangeRequest {
        key: Bytes::from_static(b"/cold/"),
        range_end: Bytes::from_static(b"/cold0"),
        limit: 3,
        ..Default::default()
    }).unwrap();
    assert_eq!(lim.count, 8);
    assert_eq!(lim.kvs.len(), 3);
    assert!(lim.more);
    assert!(lim.kvs[1].value.starts_with(b"updated-cold-payload-0001-"));

    // Value-Compare CAS on non-resident cold key MUST hydrate and match!
    let expected_k3 = exact.kvs[0].value.replace_prefix_for_test(b"0001", b"0003");
    let cas = sm.apply_batch(&[LogEntry {
        index: 100,
        term: 1,
        command: Command::Txn(TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Value as i32,
                key: Bytes::from_static(b"/cold/k3"),
                target_union: Some(TargetUnion::Value(Bytes::from(expected_k3))),
                range_end: Bytes::new(),
            }],
            success: vec![],
            failure: vec![],
        }),
    }]);
    match cas[0].as_ref().unwrap() {
        ApplyResult::Txn(tr) => assert!(tr.succeeded, "Value CAS on cold key must succeed"),
        _ => unreachable!(),
    }

    // Incremental non-physical compact to rev 11 (an overwrite revision whose prev_rev is rev 10!),
    // then Watch replay from rev 11 with `prev_kv = true`!
    sm.apply_batch(&[LogEntry {
        index: 101,
        term: 1,
        command: Command::Compact(retcd::proto::etcdserverpb::CompactionRequest { revision: 11, physical: false }),
    }]);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let (tx_w, mut rx_w) = tokio::sync::mpsc::channel(64);
    sm.watch_hub().create_watcher(
        99,
        1,
        &WatchCreateRequest {
            key: Bytes::from_static(b"/cold/"),
            range_end: Bytes::from_static(b"/cold0"),
            start_revision: 11,
            prev_kv: true,
            ..Default::default()
        },
        tx_w,
    );
    assert!(rx_w.recv().await.unwrap().created);
    // First replayed revision is rev 11 (overwrite of /cold/k4 whose prev_rev=10 < compacted_rev=11!)
    let replay_11 = tokio::time::timeout(Duration::from_secs(2), rx_w.recv()).await.unwrap().unwrap();
    assert_eq!(replay_11.header.unwrap().revision, 11);
    assert_eq!(
        replay_11.events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b"s4",
        "prev_rev pointer must resolve prev_kv (rev 10) even when compacted to rev 11!"
    );

    let _ = shutdown_tx.send(true);
    let _ = catchup.await;
    let _ = comp_worker.await;
}

trait ReplaceBytesExt {
    fn replace_prefix_for_test(&self, from: &[u8], to: &[u8]) -> Vec<u8>;
}
impl ReplaceBytesExt for Bytes {
    fn replace_prefix_for_test(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        let mut v = self.to_vec();
        if let Some(pos) = v.windows(from.len()).position(|w| w == from) {
            v[pos..pos + to.len()].copy_from_slice(to);
        }
        v
    }
}

/// Verification test for P1-6 (`PrefixWatchTrie` incl. `0xFF` prefix), P1-7 (dirty-only `LeaseCheckpoint` +
/// `LeaseRevokeBatch`), and P2-10 (`grpc.health.v1.Health` + HTTP Prometheus `/metrics` & `/healthz`).
#[tokio::test]
async fn prop_prefix_trie_dirty_leases_health_and_metrics() {
    use retcd::proto::healthpb::{HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        metrics_listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        data_dir: dir.path().to_path_buf(),
        ..ServerConfig::default()
    };
    let server = retcd::RetcdServer::start(cfg).await.unwrap();

    // 1. gRPC Health Check (`SERVING`)
    let mut hcli = HealthClient::connect(server.endpoint_url()).await.unwrap();
    let hresp = hcli.check(HealthCheckRequest { service: String::new() }).await.unwrap().into_inner();
    assert_eq!(hresp.status, ServingStatus::Serving as i32);

    // 2. HTTP `/healthz` and Prometheus `/metrics`
    let maddr = server.metrics_addr().expect("metrics addr");
    for (path, needle) in [("/healthz", "\"health\":\"true\""), ("/metrics", "retcd_mvcc_current_revision")] {
        let mut sock = tokio::net::TcpStream::connect(maddr).await.unwrap();
        sock.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes()).await.unwrap();
        let mut buf = String::new();
        sock.read_to_string(&mut buf).await.unwrap();
        assert!(buf.contains("200 OK") && buf.contains(needle), "unexpected HTTP response for {path}: {buf}");
    }

    // 3. Dirty-only Lease Checkpoints & Batched LeaseRevokeBatch
    let sm = server.engine().state_machine();
    server.engine().propose(Command::LeaseGrant { id: 101, ttl: 60 }).await.unwrap();
    server.engine().propose(Command::LeaseGrant { id: 102, ttl: 60 }).await.unwrap();
    assert!(sm.collect_dirty_lease_checkpoints(100).is_empty(), "newly granted un-renewed leases must not be dirty");
    server.engine().renew_lease(101).await.unwrap();
    let dirty = sm.collect_dirty_lease_checkpoints(100);
    assert_eq!(dirty.len(), 1);
    assert_eq!(dirty[0].0, 101);
    server.engine().propose(Command::LeaseCheckpoint { updates: dirty }).await.unwrap();
    assert!(sm.collect_dirty_lease_checkpoints(100).is_empty(), "checkpoint must clear dirty bit");

    server.engine().propose(Command::LeaseRevokeBatch { ids: vec![101, 102] }).await.unwrap();
    assert_eq!(sm.lease_leases().leases.len(), 0);

    // 4. PrefixWatchTrie with 500 prefixes + `0xFF` all-ones prefix edge case
    let hub = sm.watch_hub();
    let mut target_rx = None;
    let mut _guards = Vec::new();
    for p in 0..500u32 {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        hub.create_watcher(
            1000 + p as u64,
            1,
            &WatchCreateRequest {
                key: Bytes::from(format!("/trie/{p:04}/")),
                range_end: Bytes::from(format!("/trie/{p:04}0")),
                ..Default::default()
            },
            tx,
        );
        if p == 250 { target_rx = Some(rx); } else { _guards.push(rx); }
    }
    let (tx_ff, rx_ff) = tokio::sync::mpsc::channel(16);
    hub.create_watcher(
        9999,
        1,
        &WatchCreateRequest {
            key: Bytes::from_static(&[0xff, 0xff]),
            range_end: Bytes::from_static(&[0x00]),
            ..Default::default()
        },
        tx_ff,
    );
    let mut frx = rx_ff;

    server.engine().propose(Command::Put(PutRequest {
        key: Bytes::from_static(b"/trie/0250/pod-a"),
        value: Bytes::from_static(b"ok"),
        ..Default::default()
    })).await.unwrap();
    server.engine().propose(Command::Put(PutRequest {
        key: Bytes::from_static(&[0xff, 0xff, 0x01]),
        value: Bytes::from_static(b"ff"),
        ..Default::default()
    })).await.unwrap();

    let mut trx = target_rx.unwrap();
    assert!(trx.recv().await.unwrap().created);
    let ev_msg = trx.recv().await.unwrap();
    assert_eq!(ev_msg.events[0].kv.as_ref().unwrap().key.as_ref(), b"/trie/0250/pod-a");

    assert!(frx.recv().await.unwrap().created);
    let ff_msg = frx.recv().await.unwrap();
    assert_eq!(ff_msg.events[0].kv.as_ref().unwrap().key.as_ref(), &[0xff, 0xff, 0x01]);

    server.shutdown().await;
}

/// Property test for BUG #10: overlapping back-to-back `Compact(r1)` -> `Compact(r2)` mid-cursor
/// MUST NOT skip keys before the cursor when `r2 > r1`, AND path-compressed `PrefixRadixNode`
/// edge splitting/recompression on insert/cancel MUST stay 100% consistent with `KeyRange::contains`.
#[test]
fn prop_bug10_overlapping_incremental_compaction_and_radix_recompression() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        compaction_batch_size: 64, // will hold 150 keys so 1 pass takes 3 chunks!
        ..ServerConfig::default()
    };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

    // Create 150 keys (`k-000`..`k-149`), then overwrite all 150 twice so each key has 3 revisions.
    let mut idx = 0u64;
    for round in 0..3u8 {
        let batch: Vec<LogEntry> = (0..150u16)
            .map(|k| {
                idx += 1;
                LogEntry {
                    index: idx,
                    term: 1,
                    command: Command::Put(PutRequest {
                        key: Bytes::from(format!("k-{k:03}")),
                        value: Bytes::from(vec![round]),
                        ..Default::default()
                    }),
                }
            })
            .collect();
        sm.apply_batch(&batch);
    }

    // Issue Compact(r1 = 160), step ONLY ONCE (cursor stops at k-063!), then immediately issue Compact(r2 = 450)!
    sm.apply_batch(&[LogEntry {
        index: idx + 1,
        term: 1,
        command: Command::Compact(retcd::proto::etcdserverpb::CompactionRequest { revision: 160, physical: false }),
    }]);
    assert!(!sm.compact_one_step(redb::Durability::None), "first chunk must not complete 150 keys");

    // Overlapping second compact to rev 450 BEFORE the first sweep completes!
    sm.apply_batch(&[LogEntry {
        index: idx + 2,
        term: 1,
        command: Command::Compact(retcd::proto::etcdserverpb::CompactionRequest { revision: 450, physical: false }),
    }]);

    // Drain all remaining incremental steps and verify k-000 (which was BEFORE the mid-sweep cursor!)
    // had ALL obsolete revisions (< 300) physically pruned from `redb`, not skipped!
    sm.drain_pending_compaction();
    let remaining = sm.store().read_snapshot().unwrap().scan_all_revisions().unwrap();
    let k0_revs: Vec<i64> = remaining
        .iter()
        .filter(|r| r.kv.as_ref().is_some_and(|kv| kv.key.as_ref() == b"k-000"))
        .map(|r| r.main_revision)
        .collect();
    assert_eq!(k0_revs.len(), 1, "k-000 before mid-sweep cursor must be fully compacted to rev 450, got {k0_revs:?}");

    // Exercise path-compressed PrefixRadixNode split + re-compress on add/cancel cycles!
    let hub = sm.watch_hub();
    let prefixes: &[(&[u8], &[u8])] = &[
        (b"/app/v1/alpha/", b"/app/v1/alpha0"),
        (b"/app/v1/beta/", b"/app/v1/beta0"),
        (b"/app/v1/", b"/app/v10"),
        (b"/app/", b"/app0"),
        (b"/app/v2/gamma/", b"/app/v2/gamma0"),
    ];
    let mut rxs = Vec::new();
    for (i, &(s, e)) in prefixes.iter().enumerate() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        hub.create_watcher(1, i as i64, &WatchCreateRequest { key: Bytes::from_static(s), range_end: Bytes::from_static(e), ..Default::default() }, tx);
        assert!(rx.try_recv().unwrap().created);
        rxs.push(rx);
    }
    // Cancel intermediate nodes to force edge re-compression!
    hub.cancel_watcher(1, 1); // /app/v1/beta/
    hub.cancel_watcher(1, 2); // /app/v1/
    assert!(rxs[1].try_recv().unwrap().canceled);
    assert!(rxs[2].try_recv().unwrap().canceled);

    // Put under /app/v1/alpha/x -> MUST still hit watchers 0 (/app/v1/alpha/) and 3 (/app/), NOT 4!
    sm.apply_batch(&[LogEntry {
        index: idx + 3,
        term: 1,
        command: Command::Put(PutRequest {
            key: Bytes::from_static(b"/app/v1/alpha/x"),
            value: Bytes::from_static(b"ok"),
            ..Default::default()
        }),
    }]);
    assert_eq!(rxs[0].try_recv().unwrap().events.len(), 1);
    assert_eq!(rxs[3].try_recv().unwrap().events.len(), 1);
    assert!(rxs[4].try_recv().is_err());
}

/// Property test for `SegmentedRaftWal` crash safety: appending arbitrary torn/corrupted trailing
/// bytes (simulating power loss mid-write) MUST recover all prior valid votes/frames cleanly.
#[tokio::test]
async fn prop_segmented_wal_torn_tail_recovery() {
    use openraft::storage::{RaftLogReader, RaftLogStorage};
    use retcd::consensus::raft_log::RedbRaftLogStore;
    use std::io::Write;

    let dir = TempDir::new().unwrap();
    {
        let mut wal = RedbRaftLogStore::open(dir.path()).unwrap();
        for term in 1..=5u64 {
            wal.save_vote(&openraft::Vote::new(term, 2)).await.unwrap();
        }
        assert_eq!(wal.read_vote().await.unwrap(), Some(openraft::Vote::new(5, 2)));
    }

    // Corrupt tail of the active segment with garbage bytes (half-written frame!)
    let wal_seg = dir.path().join("wal").join("seg-0000000000000001.wal");
    let valid_len = std::fs::metadata(&wal_seg).unwrap().len();
    {
        let mut f = std::fs::OpenOptions::new().append(true).open(&wal_seg).unwrap();
        f.write_all(&[0x01, 0xff, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x42]).unwrap();
        f.sync_data().unwrap();
    }
    assert!(std::fs::metadata(&wal_seg).unwrap().len() > valid_len);

    // Reopen MUST truncate torn tail cleanly and recover Vote(5, 2) + accept further writes!
    let mut wal2 = RedbRaftLogStore::open(dir.path()).unwrap();
    assert_eq!(std::fs::metadata(&wal_seg).unwrap().len(), valid_len);
    assert_eq!(wal2.read_vote().await.unwrap(), Some(openraft::Vote::new(5, 2)));
    wal2.save_vote(&openraft::Vote::new(6, 3)).await.unwrap();
    drop(wal2);

    let mut wal3 = RedbRaftLogStore::open(dir.path()).unwrap();
    assert_eq!(wal3.read_vote().await.unwrap(), Some(openraft::Vote::new(6, 3)));
}
