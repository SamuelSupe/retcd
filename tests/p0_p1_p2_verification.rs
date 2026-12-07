use std::collections::BTreeMap;
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use etcd_client::{
    AlarmAction, AlarmType, Client, ConnectOptions, Permission, PermissionType,
};
use openraft::storage::{RaftLogReader, RaftLogStorage};
use openraft::vote::RaftLeaderId;
use openraft::{Entry, EntryPayload, LogId, Vote};
use rand::RngExt;
use retcd::config::AutoCompactionMode;
use retcd::consensus::raft_log::SegmentedRaftWal;
use retcd::consensus::raft_sm::{PersistedRaftSmState, RAFT_SM_STATE_KEY};
use retcd::consensus::raft_types::bin_codec;
use retcd::consensus::standalone::StandaloneEngine;
use retcd::consensus::{Command, ConsensusEngine, LogEntry, RetcdStateMachine};
use retcd::metrics::RetcdMetrics;
use retcd::mvcc::key_index::{KeyIndex, Revision};
use retcd::mvcc::range::KeyRange;
use retcd::proto::etcdserverpb::{PutRequest, RangeRequest, WatchCreateRequest};
use retcd::proto::mvccpb;
use retcd::storage::RedbStore;
use retcd::{RetcdServer, ServerConfig};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

/// P0-1: Verifies (a) 0-byte active WAL segment gets `WAL_MAGIC` repaired before append,
/// (b) corrupted 4 GiB length field never triggers OOM panic, and
/// (c) WAL RAM cache budget spills older entries to cold disk segments & reads them back cleanly.
#[tokio::test]
async fn p0_wal_zero_byte_magic_oom_guard_and_cold_spill() {
    // (a) 0-byte active segment created just before power loss -> must rewrite WAL_MAGIC on open!
    let dir_zero = TempDir::new().unwrap();
    let wal_dir = dir_zero.path().join("wal");
    std::fs::create_dir_all(&wal_dir).unwrap();
    let seg1 = wal_dir.join("seg-0000000000000001.wal");
    std::fs::File::create(&seg1).unwrap();
    assert_eq!(std::fs::metadata(&seg1).unwrap().len(), 0);

    {
        let mut wal = SegmentedRaftWal::open(dir_zero.path()).unwrap();
        assert_eq!(std::fs::metadata(&seg1).unwrap().len(), 4, "must write WAL_MAGIC");
        wal.save_vote(&Vote::new(7, 1)).await.unwrap();
    }
    {
        let mut wal2 = SegmentedRaftWal::open(dir_zero.path()).unwrap();
        assert_eq!(wal2.read_vote().await.unwrap(), Some(Vote::new(7, 1)));

        // (b) Corrupt tail with huge 4 GiB frame length (`u32::MAX`) -> MUST NOT OOM panic!
        let valid_len = std::fs::metadata(&seg1).unwrap().len();
        drop(wal2);
        {
            let mut f = std::fs::OpenOptions::new().append(true).open(&seg1).unwrap();
            let mut bad_hdr = [0u8; 9];
            bad_hdr[0] = 1; // TAG_APPEND
            bad_hdr[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
            bad_hdr[5..9].copy_from_slice(&0x1234_5678u32.to_le_bytes());
            f.write_all(&bad_hdr).unwrap();
            f.sync_data().unwrap();
        }
        let mut wal3 = SegmentedRaftWal::open(dir_zero.path()).unwrap();
        assert_eq!(std::fs::metadata(&seg1).unwrap().len(), valid_len, "corrupt 4GiB header truncated cleanly");
        assert_eq!(wal3.read_vote().await.unwrap(), Some(Vote::new(7, 1)));
    }

    // (c) WAL RAM cache budget + transparent cold disk read-back!
    let dir_cold = TempDir::new().unwrap();
    {
        let mut wal = SegmentedRaftWal::open_with_options(dir_cold.path(), 512, None).unwrap();
        for i in 1..=40u64 {
            let entry: retcd::consensus::raft_types::RetcdEntry = Entry {
                log_id: LogId::new(openraft::impls::leader_id_adv::LeaderId::new(1, 1), i),
                payload: EntryPayload::Normal(Command::Put(PutRequest {
                    key: Bytes::from(format!("/cold/k-{i:03}")),
                    value: Bytes::from(vec![b'x'; 256]),
                    ..Default::default()
                })),
            };
            // Append via RaftLogStorage::append using IOFlushed? Wait: test cold spill via reopen
            // OR direct segment replay with tiny 512B budget!
            let seg_path = dir_cold.path().join("wal").join("seg-0000000000000001.wal");
            let payload = bin_codec::encode(&vec![entry]).unwrap();
            let len_le = (payload.len() as u32).to_le_bytes();
            let mut h = crc32fast::Hasher::new();
            h.update(&[1u8]);
            h.update(&len_le);
            h.update(&payload);
            let crc = h.finalize().to_le_bytes();
            let mut f = std::fs::OpenOptions::new().append(true).open(&seg_path).unwrap();
            f.write_all(&[1u8]).unwrap();
            f.write_all(&len_le).unwrap();
            f.write_all(&crc).unwrap();
            f.write_all(&payload).unwrap();
            f.sync_data().unwrap();
            let _ = &mut wal;
        }
    }
    let mut wal_cold = SegmentedRaftWal::open_with_options(dir_cold.path(), 512, None).unwrap();
    assert!(wal_cold.cached_bytes() <= 512, "cached_bytes={} must respect 512B RAM budget", wal_cold.cached_bytes());
    let state = wal_cold.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id.unwrap().index, 40);

    let all = wal_cold.try_get_log_entries(1..=40).await.unwrap();
    assert_eq!(all.len(), 40, "all 40 cold+hot entries must read back cleanly from WAL segments");
    for (idx, e) in all.iter().enumerate() {
        assert_eq!(e.log_id.index, (idx + 1) as u64);
    }
}

/// P0-2: Atomic point-in-time snapshot export guarantees `RAFT_SM_STATE_KEY` and `StoreMeta`
/// come from the EXACT same `redb::ReadTransaction` even under concurrent `apply()`.
#[test]
fn p0_atomic_point_in_time_snapshot_export_under_concurrent_apply() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig { data_dir: dir.path().to_path_buf(), ..ServerConfig::default() };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let sm_w = sm.clone();
    let stop_w = stop.clone();
    let writer = std::thread::spawn(move || {
        for idx in 1..=300u64 {
            if stop_w.load(Ordering::Relaxed) { break; }
            let st = PersistedRaftSmState {
                last_applied_log_id: Some(LogId::new(openraft::impls::leader_id_adv::LeaderId::new(1, 1), idx)),
                ..Default::default()
            };
            let blob = bin_codec::encode(&st).unwrap();
            let entry = LogEntry {
                index: idx,
                term: 1,
                command: Command::Put(PutRequest {
                    key: Bytes::from(format!("/snap/k-{idx}")),
                    value: Bytes::from("v"),
                    ..Default::default()
                }),
            };
            sm_w.apply_batch_with_raft_meta(&[entry], Some((RAFT_SM_STATE_KEY, blob, idx, 1)));
        }
    });

    for snap_i in 0..25u64 {
        let p = dir.path().join(format!("snap-{snap_i}.bin"));
        let (_, raft_blob) = sm.export_snapshot_file_with_raft_meta(&p, Some(RAFT_SM_STATE_KEY)).unwrap();
        if let Some(blob) = raft_blob {
            let st: PersistedRaftSmState = bin_codec::decode(&blob).unwrap();
            let restored_dir = TempDir::new().unwrap();
            let restored_meta = RedbStore::restore_from_snapshot_file(&p, restored_dir.path(), None, None).unwrap();
            assert_eq!(
                st.last_applied_log_id.unwrap().index,
                restored_meta.applied_index,
                "snapshot raft_sm_state index MUST atomically equal StoreMeta.applied_index"
            );
        }
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}

/// P0-3 & P1-4: Overlapping Watch catch-up scan coalescing + secondary `by_stream`/`progress_watchers` indices.
#[tokio::test]
async fn p0_p1_watch_coalesced_catchup_and_secondary_indices() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig { data_dir: dir.path().to_path_buf(), ..ServerConfig::default() };
    let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
    let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

    for i in 1..=20u64 {
        sm.apply_batch(&[LogEntry {
            index: i,
            term: 1,
            command: Command::Put(PutRequest {
                key: Bytes::from("/hot/key"),
                value: Bytes::from(format!("v-{i}")),
                ..Default::default()
            }),
        }]);
    }

    let hub = sm.watch_hub().clone();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let bg = tokio::spawn({
        let hub = hub.clone();
        async move { hub.run_catchup_loop(shutdown_rx).await }
    });

    // Spawn 10 overlapping historical watchers starting at staggered revisions 2..11 (mixing prev_kv true/false)
    let mut rxs = Vec::new();
    for i in 0..10u64 {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        hub.create_watcher(
            i + 1,
            0,
            &WatchCreateRequest {
                key: Bytes::from_static(b"/hot/key"),
                start_revision: (i + 2) as i64,
                prev_kv: i % 2 == 0,
                progress_notify: i == 0,
                ..Default::default()
            },
            tx,
        );
        rxs.push(rx);
    }

    // All 10 watchers must catch up to rev 21 cleanly!
    for (i, rx) in rxs.iter_mut().enumerate() {
        let mut received = 0usize;
        let expected = 21 - (i + 2) + 1;
        tokio::time::timeout(Duration::from_secs(5), async {
            while received < expected {
                let msg = rx.recv().await.unwrap();
                if msg.created { continue; }
                for ev in &msg.events {
                    if i % 2 == 0 && ev.kv.as_ref().unwrap().mod_revision > 2 {
                        assert!(ev.prev_kv.is_some(), "prev_kv watcher must receive prev_kv");
                    } else if i % 2 == 1 {
                        assert!(ev.prev_kv.is_none(), "non-prev_kv watcher must strip prev_kv");
                    }
                    received += 1;
                }
            }
        })
        .await
        .expect("coalesced catchup must deliver all revisions");
    }

    // Exercise `broadcast_progress_notify` (only stream 1 has progress_notify=true!) and `remove_stream`
    hub.broadcast_progress_notify();
    let pmsg = rxs[0].try_recv().expect("progress_notify watcher must receive progress");
    assert!(pmsg.events.is_empty() && !pmsg.created && !pmsg.canceled);
    assert!(rxs[1].try_recv().is_err(), "non-progress_notify watcher must not receive broadcast");

    hub.remove_stream(1);
    assert_eq!(sm.metrics().snapshot().synced_watchers, 9);

    let _ = shutdown_tx.send(true);
    let _ = bg.await;
}

/// P1-1: Order-Statistic B-Tree (`LiveIndex` inside `KeyIndex`) oracle verification across 2,000 random
/// inserts/updates/deletes (exercising leaf splits, internal node splits, and sibling merges).
#[test]
fn p1_order_statistic_btree_randomized_oracle() {
    let dir = TempDir::new().unwrap();
    let (store, _) = RedbStore::open(dir.path(), Some(1), Some(1)).unwrap();
    let mut ki = KeyIndex::new();
    let mut oracle: BTreeMap<Bytes, i64> = BTreeMap::new();
    let mut rng = rand::rng();

    for step in 1..=2_000i64 {
        let k_num: u32 = rng.random_range(0..400);
        let key = Bytes::from(format!("/os/k-{k_num:04}"));
        let do_delete = rng.random_ratio(1, 3);
        if do_delete {
            ki.tombstone(key.clone(), Revision::new(step, 0));
            oracle.remove(&key);
        } else {
            let kv = Arc::new(mvccpb::KeyValue {
                key: key.clone(),
                value: Bytes::from(format!("v-{step}")),
                create_revision: step,
                mod_revision: step,
                version: 1,
                lease: 0,
            });
            ki.put(key.clone(), Revision::new(step, 0), kv);
            oracle.insert(key, step);
        }
        assert_eq!(ki.live_key_count(), oracle.len());

        if step % 20 == 0 {
            let lo: u32 = rng.random_range(0..400);
            let hi: u32 = rng.random_range(lo + 1..=405);
            let start = Bytes::from(format!("/os/k-{lo:04}"));
            let end = Bytes::from(format!("/os/k-{hi:04}"));
            let range = KeyRange::from_etcd(start.clone(), end.clone()).unwrap();

            let expected_keys: Vec<Bytes> = oracle
                .range(start.clone()..end.clone())
                .map(|(k, _)| k.clone())
                .collect();

            // Verify O(log N) count_only matches oracle!
            let (_, cnt, _) = ki
                .range_latest_fast(
                    &store,
                    &range,
                    &RangeRequest { key: start.clone(), range_end: end.clone(), count_only: true, ..Default::default() },
                )
                .unwrap();
            assert_eq!(cnt as usize, expected_keys.len());

            // Verify limit=7 scan matches oracle prefix!
            let (kvs, cnt2, more) = ki
                .range_latest_fast(
                    &store,
                    &range,
                    &RangeRequest { key: start, range_end: end, limit: 7, ..Default::default() },
                )
                .unwrap();
            assert_eq!(cnt2 as usize, expected_keys.len());
            assert_eq!(more, expected_keys.len() > 7);
            let got_keys: Vec<Bytes> = kvs.into_iter().map(|kv| kv.key).collect();
            assert_eq!(got_keys, expected_keys[..expected_keys.len().min(7)]);
        }
    }
}

/// P1-2: True power-loss crash recovery for `StandaloneWal`!
/// Captures `retcd.redb` BEFORE writes, writes 30 keys via `StandaloneEngine`, then overwrites
/// `retcd.redb` with the stale pre-write copy (simulating OS discarding ALL `Durability::None` pages!),
/// leaving ONLY `standalone_wal/seg-*.wal` on disk -> verifies all 30 keys replay cleanly!
#[tokio::test]
async fn p1_standalone_segmented_wal_crash_recovery() {
    let dir = TempDir::new().unwrap();
    let cfg = ServerConfig {
        data_dir: dir.path().to_path_buf(),
        db_sync_interval_ms: 0,
        ..ServerConfig::default()
    };
    let stale_db_backup = dir.path().join("retcd.redb.pre_crash_backup");
    {
        let (store, meta) = RedbStore::open(&cfg.data_dir, Some(99), Some(1)).unwrap();
        // Snapshot the clean empty `retcd.redb` at revision 1 BEFORE any writes!
        std::fs::copy(dir.path().join("retcd.redb"), &stale_db_backup).unwrap();
        let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();
        let eng = StandaloneEngine::start(sm, 64).unwrap();
        for i in 0..30u64 {
            eng.propose(Command::Put(PutRequest {
                key: Bytes::from(format!("/swal/k-{i:02}")),
                value: Bytes::from(format!("val-{i}")),
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        drop(eng);
        // Yield briefly so the background worker exits upon channel close and releases redb's file lock.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Overwrite `retcd.redb` with the stale pre-write DB (simulating power loss losing 100% of Durability::None pages!).
    std::fs::copy(&stale_db_backup, dir.path().join("retcd.redb")).unwrap();

    // Verify `retcd.redb` alone has 0 keys, then `StandaloneEngine::start` replays all 30 from `standalone_wal`!
    let (store2, meta2) = RedbStore::open(&cfg.data_dir, Some(99), Some(1)).unwrap();
    assert_eq!(meta2.current_revision, 1, "stale retcd.redb must be at rev 1 before WAL replay");
    let sm2 = RetcdStateMachine::open(&cfg, Arc::new(store2), meta2, Arc::new(RetcdMetrics::new())).unwrap();
    let eng2 = StandaloneEngine::start(sm2.clone(), 64).unwrap();
    let resp = eng2
        .range(&RangeRequest {
            key: Bytes::from_static(b"/swal/"),
            range_end: Bytes::from_static(b"/swal0"),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(resp.count, 30, "all 30 writes must survive power loss via StandaloneWal replay");
    eng2.shutdown().await;
}

/// P0-4 + P1-3 + P2-1 + P2-2: Zero-temp streaming snapshot + CLI restore, Quota/NOSPACE alarm,
/// Periodic Auto-Compaction, and Hardened `/metrics` with Latency Histograms!
#[tokio::test]
async fn p0_p1_p2_streaming_snapshot_restore_quota_periodic_compact_and_histograms() {
    // 1. Streaming snapshot (zero temp file) + `RedbStore::restore_from_snapshot_file` + `/metrics` histograms
    let dir1 = TempDir::new().unwrap();
    let cfg1 = ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir1.path().to_path_buf(),
        metrics_listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        auto_compaction_mode: AutoCompactionMode::Periodic,
        auto_compaction_retention_secs: 1,
        ..ServerConfig::default()
    };
    let srv1 = RetcdServer::start(cfg1).await.unwrap();
    let mut cli1 = Client::connect([srv1.endpoint_url()], None).await.unwrap();

    for i in 1..=5 {
        cli1.put("/app/v", format!("val-{i}"), None).await.unwrap();
    }
    let _ = cli1.get("/app/v", None).await.unwrap();

    // Open a Slowloris connection to `/metrics` (sends nothing) and verify normal scrape still responds immediately!
    let m_addr = srv1.metrics_addr().unwrap();
    let _slowloris = TcpStream::connect(m_addr).await.unwrap();

    let mut sock = TcpStream::connect(m_addr).await.unwrap();
    sock.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
    let mut body = String::new();
    sock.read_to_string(&mut body).await.unwrap();
    assert!(body.contains("retcd_raft_wal_fsync_duration_seconds_bucket"));
    assert!(body.contains("retcd_apply_batch_duration_seconds_bucket"));
    assert!(body.contains("retcd_grpc_range_duration_seconds_bucket"));
    assert!(body.contains("retcd_grpc_put_duration_seconds_bucket"));
    assert!(body.contains("retcd_alarms_active 0"));

    // Wait >1.3s and verify Periodic Auto-Compaction advanced `compacted_revision`!
    tokio::time::sleep(Duration::from_millis(1400)).await;
    cli1.put("/app/after", "v", None).await.unwrap();
    let comp_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while srv1.engine().state_machine().meta().compacted_revision == 0 && tokio::time::Instant::now() < comp_deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        srv1.engine().state_machine().meta().compacted_revision > 0,
        "periodic auto-compaction must advance compacted_revision"
    );

    // Capture Maintenance::Snapshot stream -> verify ZERO temp files left in `data_dir/snapshots/`!
    let snap_file = dir1.path().join("captured.snap");
    {
        let mut out = std::fs::File::create(&snap_file).unwrap();
        let mut stream = cli1.snapshot().await.unwrap();
        while let Some(chunk) = stream.message().await.unwrap() {
            out.write_all(chunk.blob()).unwrap();
        }
        out.sync_all().unwrap();
    }
    assert!(!dir1.path().join("snapshots").exists(), "streaming snapshot must not create temp files on disk");
    srv1.shutdown().await;

    // Restore snapshot into a brand-new data_dir via the actual `retcd snapshot restore` CLI subcommand!
    let dir_restored = TempDir::new().unwrap();
    let cli_out = std::process::Command::new(env!("CARGO_BIN_EXE_retcd"))
        .args([
            "snapshot",
            "restore",
            snap_file.to_str().unwrap(),
            "--data-dir",
            dir_restored.path().to_str().unwrap(),
            "--cluster-id",
            "555",
            "--member-id",
            "9",
        ])
        .output()
        .expect("run retcd snapshot restore");
    assert!(
        cli_out.status.success(),
        "retcd snapshot restore failed: {}",
        String::from_utf8_lossy(&cli_out.stderr)
    );

    let srv_r = RetcdServer::start(ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir_restored.path().to_path_buf(),
        auto_compaction_retention_revisions: 0,
        ..ServerConfig::default()
    })
    .await
    .unwrap();
    let mut cli_r = Client::connect([srv_r.endpoint_url()], None).await.unwrap();
    let got = cli_r.get("/app/v", None).await.unwrap();
    assert_eq!(got.header().unwrap().cluster_id(), 555);
    assert_eq!(got.header().unwrap().member_id(), 9);
    assert_eq!(got.kvs()[0].value(), b"val-5");
    srv_r.shutdown().await;

    // 2. Storage Quota & NOSPACE Alarm Lifecycle
    let dir_q = TempDir::new().unwrap();
    let srv_q = RetcdServer::start(ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir_q.path().to_path_buf(),
        quota_backend_bytes: 1, // tiny quota triggers immediately!
        auto_compaction_retention_revisions: 0,
        ..ServerConfig::default()
    })
    .await
    .unwrap();
    let mut cli_q = Client::connect([srv_q.endpoint_url()], None).await.unwrap();

    // Put must fail with NOSPACE and activate Nospace alarm
    let err = cli_q.put("/quota/k", "v", None).await.unwrap_err();
    assert!(err.to_string().contains("database space exceeded"), "got: {err}");

    let alarms = cli_q.alarm(AlarmAction::Get, AlarmType::None, None).await.unwrap();
    assert_eq!(alarms.alarms().len(), 1);
    assert_eq!(alarms.alarms()[0].alarm(), AlarmType::Nospace);

    let st = cli_q.status().await.unwrap();
    assert!(!st.errors().is_empty());

    // DeleteRange must still be allowed while NOSPACE alarm is active!
    cli_q.delete("/quota/k", None).await.unwrap();

    // Deactivate alarm
    let disarmed = cli_q.alarm(AlarmAction::Deactivate, AlarmType::Nospace, None).await.unwrap();
    assert_eq!(disarmed.alarms().len(), 1);
    let after = cli_q.alarm(AlarmAction::Get, AlarmType::None, None).await.unwrap();
    assert!(after.alarms().is_empty());

    srv_q.shutdown().await;
}

/// P2-3: Full Distributed ETCD v3 Auth / RBAC across a live 3-Node Raft Cluster!
/// Tests root enable, unauthenticated rejection, prefix READ-only role, cross-node Follower auth
/// with stateless HMAC tokens, password change token invalidation, and auth disable.
#[tokio::test]
async fn p2_distributed_3node_auth_rbac() {
    let peer_addrs = [free_addr(), free_addr(), free_addr()];
    let initial_cluster: Vec<String> = peer_addrs
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{}=http://{a}", i + 1))
        .collect();

    let mut dirs = Vec::new();
    let mut servers = Vec::new();
    for (i, &pa) in peer_addrs.iter().enumerate() {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            name: format!("auth-{}", i + 1),
            cluster_id: Some(8888),
            member_id: Some((i + 1) as u64),
            peer_listen_addr: Some(pa),
            initial_cluster: initial_cluster.clone(),
            raft_heartbeat_interval_ms: 80,
            raft_election_timeout_min_ms: 250,
            raft_election_timeout_max_ms: 500,
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        servers.push(RetcdServer::start(cfg).await.unwrap());
        dirs.push(dir);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !servers.iter().any(|s| s.is_leader()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let leader_idx = servers.iter().position(|s| s.is_leader()).unwrap();
    let follower_idx = (leader_idx + 1) % 3;
    let leader_ep = servers[leader_idx].endpoint_url();
    let follower_ep = servers[follower_idx].endpoint_url();

    let mut anon = Client::connect([&leader_ep], None).await.unwrap();
    anon.put("/pub/hello", "world", None).await.unwrap();
    anon.put("/secret/key", "top-secret", None).await.unwrap();

    // Enabling auth without root user must fail
    assert!(anon.auth_enable().await.is_err());

    // Create root user + root role, grant root role, create alice with READ-only on /pub/
    anon.user_add("root", "root-pass", None).await.unwrap();
    anon.role_add("root").await.unwrap();
    anon.user_grant_role("root", "root").await.unwrap();

    anon.user_add("alice", "alice-pass", None).await.unwrap();
    anon.role_add("pub-reader").await.unwrap();
    anon.role_grant_permission(
        "pub-reader",
        Permission::new(PermissionType::Read, b"/pub/").with_prefix(),
    )
    .await
    .unwrap();
    anon.user_grant_role("alice", "pub-reader").await.unwrap();

    // Enable Auth across the 3-node cluster!
    anon.auth_enable().await.unwrap();

    // Unauthenticated requests MUST fail now!
    assert!(anon.get("/pub/hello", None).await.is_err());
    assert!(anon.put("/pub/hello", "no-auth", None).await.unwrap_err().to_string().contains("invalid auth token"));

    // Authenticate as `alice` directly against the FOLLOWER node!
    let mut alice = Client::connect(
        [&follower_ep],
        Some(ConnectOptions::new().with_user("alice", "alice-pass")),
    )
    .await
    .unwrap();

    // Alice CAN read /pub/hello on Follower
    let r = alice.get("/pub/hello", None).await.unwrap();
    assert_eq!(r.kvs()[0].value(), b"world");

    // Alice CANNOT write /pub/hello or read /secret/key
    assert!(alice.put("/pub/hello", "denied", None).await.unwrap_err().to_string().contains("permission denied"));
    assert!(alice.get("/secret/key", None).await.unwrap_err().to_string().contains("permission denied"));

    // Root client on Follower can read/write everything, inspect users/roles, change alice's password, and disable auth
    let mut root = Client::connect(
        [&follower_ep],
        Some(ConnectOptions::new().with_user("root", "root-pass")),
    )
    .await
    .unwrap();
    assert_eq!(root.get("/secret/key", None).await.unwrap().kvs()[0].value(), b"top-secret");
    assert_eq!(root.user_list().await.unwrap().users(), &["alice", "root"]);
    assert_eq!(root.role_list().await.unwrap().roles(), &["pub-reader", "root"]);

    // Changing alice's password invalidates her existing token immediately!
    root.user_change_password("alice", "new-alice-pass").await.unwrap();
    assert!(alice.get("/pub/hello", None).await.is_err());

    let mut alice2 = Client::connect(
        [&leader_ep],
        Some(ConnectOptions::new().with_user("alice", "new-alice-pass")),
    )
    .await
    .unwrap();
    assert_eq!(alice2.get("/pub/hello", None).await.unwrap().kvs()[0].value(), b"world");

    root.auth_disable().await.unwrap();
    assert_eq!(anon.get("/secret/key", None).await.unwrap().kvs()[0].value(), b"top-secret");

    for s in servers {
        s.shutdown().await;
    }
}
