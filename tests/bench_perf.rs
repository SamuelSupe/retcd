use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use etcd_client::Client;
use openraft::storage::{RaftLogReader, RaftLogStorage};
use retcd::consensus::raft_log::RedbRaftLogStore;
use retcd::consensus::{Command, LogEntry, RetcdStateMachine};
use retcd::metrics::RetcdMetrics;
use retcd::proto::etcdserverpb::{PutRequest, RangeRequest, WatchCreateRequest};
use retcd::storage::RedbStore;
use retcd::{RetcdServer, ServerConfig};
use tempfile::TempDir;

fn free_addr() -> std::net::SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

#[tokio::test]
#[ignore = "run explicitly with --release -- --ignored --nocapture"]
async fn benchmark_all_hot_paths() {
    println!("\n========== RETCD PERFORMANCE BENCHMARK ==========");

    // 1. StateMachine in-process Range benchmarks over 10,000 live keys
    {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig {
            data_dir: dir.path().to_path_buf(),
            ..ServerConfig::default()
        };
        let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
        let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new()))
            .unwrap();

        let entries: Vec<LogEntry> = (0..10_000u64)
            .map(|i| LogEntry {
                index: i + 1,
                term: 1,
                command: Command::Put(PutRequest {
                    key: Bytes::from(format!("/svc/item-{i:05}")),
                    value: Bytes::from(format!("{{\"ip\":\"10.0.{}.{}\",\"port\":8080}}", i / 256, i % 256)),
                    ..Default::default()
                }),
            })
            .collect();
        let t_load = Instant::now();
        sm.apply_batch(&entries);
        println!(
            "[1] Batch load 10,000 keys (1 redb txn): {:?} ({:.0} ops/s)",
            t_load.elapsed(),
            10_000.0 / t_load.elapsed().as_secs_f64()
        );

        // 1a. count_only over 10,000 keys
        let req_count = RangeRequest {
            key: Bytes::from_static(b"/svc/"),
            range_end: Bytes::from_static(b"/svc0"),
            count_only: true,
            ..Default::default()
        };
        let iters = 2_000;
        let t = Instant::now();
        for _ in 0..iters {
            let r = sm.range(&req_count).unwrap();
            assert_eq!(r.count, 10_000);
        }
        let dt = t.elapsed();
        println!(
            "[2] Range count_only (10k keys): {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / iters as f64,
            iters as f64 / dt.as_secs_f64()
        );

        // 1b. limit=10 over 10,000 keys
        let req_lim = RangeRequest {
            key: Bytes::from_static(b"/svc/"),
            range_end: Bytes::from_static(b"/svc0"),
            limit: 10,
            ..Default::default()
        };
        let t = Instant::now();
        for _ in 0..iters {
            let r = sm.range(&req_lim).unwrap();
            assert_eq!(r.kvs.len(), 10);
            assert!(r.more);
        }
        let dt = t.elapsed();
        println!(
            "[3] Range limit=10 (10k keys):   {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / iters as f64,
            iters as f64 / dt.as_secs_f64()
        );

        // 1c. Exact single-key lookup
        let req_exact = RangeRequest {
            key: Bytes::from_static(b"/svc/item-05000"),
            ..Default::default()
        };
        let iters_exact = 50_000;
        let t = Instant::now();
        for _ in 0..iters_exact {
            let r = sm.range(&req_exact).unwrap();
            assert_eq!(r.kvs.len(), 1);
        }
        let dt = t.elapsed();
        println!(
            "[4] Range exact single key:      {:.3} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / iters_exact as f64,
            iters_exact as f64 / dt.as_secs_f64()
        );

        // 1d. Watch exact dispatch (100 watchers on unrelated keys + 1 target watcher)
        let hub = sm.watch_hub();
        let mut rxs = Vec::new();
        for w in 0..100 {
            let (tx, rx) = tokio::sync::mpsc::channel(4096);
            hub.create_watcher(
                w + 1,
                0,
                &WatchCreateRequest {
                    key: Bytes::from(format!("/watch/k-{w}")),
                    ..Default::default()
                },
                tx,
            );
            rxs.push(rx);
        }
        let ev = retcd::proto::mvccpb::Event {
            r#type: 0,
            kv: Some(retcd::proto::mvccpb::KeyValue {
                key: Bytes::from_static(b"/watch/k-0"),
                value: Bytes::from_static(b"payload"),
                create_revision: 10002,
                mod_revision: 10002,
                version: 1,
                lease: 0,
            }),
            prev_kv: None,
        };
        let watch_iters = 20_000;
        let t = Instant::now();
        for i in 0..watch_iters {
            hub.publish_batches(
                10_002 + i as i64,
                1,
                Some(vec![retcd::mvcc::RevisionEvents {
                    revision: 10_002 + i as i64,
                    events: vec![ev.clone()],
                }]),
            );
            let _ = rxs[0].try_recv();
        }
        let dt = t.elapsed();
        println!(
            "[5] WatchHub exact fan-out:      {:.3} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / watch_iters as f64,
            watch_iters as f64 / dt.as_secs_f64()
        );

        // 1e. Multi-tenant PrefixWatchTrie dispatch (2,000 distinct prefix watchers!)
        let mut prefix_rxs = Vec::new();
        for p in 0..2_000u32 {
            let (tx, rx) = tokio::sync::mpsc::channel(4096);
            hub.create_watcher(
                10_000 + p as u64,
                0,
                &WatchCreateRequest {
                    key: Bytes::from(format!("/k8s/ns-{p:04}/")),
                    range_end: Bytes::from(format!("/k8s/ns-{p:04}0")),
                    ..Default::default()
                },
                tx,
            );
            prefix_rxs.push(rx);
        }
        let pev = retcd::proto::mvccpb::Event {
            r#type: retcd::proto::mvccpb::event::EventType::Put as i32,
            kv: Some(retcd::proto::mvccpb::KeyValue {
                key: Bytes::from_static(b"/k8s/ns-0042/pod-1"),
                value: Bytes::from_static(b"running"),
                create_revision: 50_000,
                mod_revision: 50_000,
                version: 1,
                lease: 0,
            }),
            prev_kv: None,
        };
        let t = Instant::now();
        for i in 0..watch_iters {
            hub.publish_batches(
                50_000 + i as i64,
                1,
                Some(vec![retcd::mvcc::RevisionEvents {
                    revision: 50_000 + i as i64,
                    events: vec![pev.clone()],
                }]),
            );
            let _ = prefix_rxs[42].try_recv();
        }
        let dt = t.elapsed();
        println!(
            "[5b] WatchHub 2k-prefix fan-out: {:.3} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / watch_iters as f64,
            watch_iters as f64 / dt.as_secs_f64()
        );

        // 1f. Historical Range(rev=9500, limit=10) & Historical Range(rev=9500, count_only) over 10k keys!
        let req_hist_lim = RangeRequest {
            key: Bytes::from_static(b"/svc/"),
            range_end: Bytes::from_static(b"/svc0"),
            revision: 9500,
            limit: 10,
            ..Default::default()
        };
        let hist_iters = 20;
        let t = Instant::now();
        for _ in 0..hist_iters {
            let r = sm.range(&req_hist_lim).unwrap();
            assert_eq!(r.kvs.len(), 10);
            assert!(r.more);
        }
        let dt = t.elapsed();
        println!(
            "[9] Hist Range(rev, limit=10):   {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / hist_iters as f64,
            hist_iters as f64 / dt.as_secs_f64()
        );

        let req_hist_cnt = RangeRequest {
            key: Bytes::from_static(b"/svc/"),
            range_end: Bytes::from_static(b"/svc0"),
            revision: 9500,
            count_only: true,
            ..Default::default()
        };
        let t = Instant::now();
        for _ in 0..hist_iters {
            let r = sm.range(&req_hist_cnt).unwrap();
            assert_eq!(r.count, 9499);
        }
        let dt = t.elapsed();
        println!(
            "[10] Hist Range(rev, count):     {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / hist_iters as f64,
            hist_iters as f64 / dt.as_secs_f64()
        );
    }

    // 2. RedbRaftLogStore read_vote + try_get_log_entries benchmark
    {
        let dir = TempDir::new().unwrap();
        let mut log_store = RedbRaftLogStore::open(dir.path()).unwrap();
        let vote = openraft::Vote::new(1, 1);
        log_store.save_vote(&vote).await.unwrap();

        let iters = 5_000;
        let t = Instant::now();
        for _ in 0..iters {
            let _ = log_store.read_vote().await.unwrap();
        }
        let dt = t.elapsed();
        println!(
            "[6] RaftLogStore read_vote:      {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / iters as f64,
            iters as f64 / dt.as_secs_f64()
        );

        // Durable WAL sequential commit benchmark (50 sequential durable writes)
        let wal_iters = 50u64;
        let t = Instant::now();
        for term in 2..=wal_iters + 1 {
            let v = openraft::Vote::new(term, 1);
            log_store.save_vote(&v).await.unwrap();
        }
        let dt = t.elapsed();
        println!(
            "[11] Raft WAL durable commit:    {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / wal_iters as f64,
            wal_iters as f64 / dt.as_secs_f64()
        );
    }

    // 3. 3-Node Raft Cluster Follower->Leader forwarded Put & Range benchmark
    {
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
                name: format!("b-{}", i + 1),
                cluster_id: Some(777),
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
        let deadline = Instant::now() + Duration::from_secs(10);
        while !servers.iter().any(|s| s.is_leader()) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let f_idx = servers.iter().position(|s| !s.is_leader()).unwrap();
        let mut f_cli = Client::connect([servers[f_idx].endpoint_url()], None)
            .await
            .unwrap();
        f_cli.put("/bench/k", "v", None).await.unwrap();

        let range_iters = 200;
        let t = Instant::now();
        for _ in 0..range_iters {
            f_cli.get("/bench/k", None).await.unwrap();
        }
        let dt = t.elapsed();
        println!(
            "[7] 3-Node Follower fwd Range:   {:.1} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / range_iters as f64,
            range_iters as f64 / dt.as_secs_f64()
        );

        let put_iters = 60;
        let t = Instant::now();
        let mut futs = Vec::new();
        let ep = servers[f_idx].endpoint_url();
        for i in 0..put_iters {
            let ep = ep.clone();
            futs.push(tokio::spawn(async move {
                let mut c = Client::connect([ep], None).await.unwrap();
                c.put(format!("/bench/p-{i}"), "val", None).await.unwrap();
            }));
        }
        for f in futs {
            f.await.unwrap();
        }
        let dt = t.elapsed();
        println!(
            "[8] 3-Node Follower 60 conc Put: {:?} ({:.0} ops/s)",
            dt,
            put_iters as f64 / dt.as_secs_f64()
        );

        // 3b. 200 concurrent Puts via reused Follower client (measures true cluster write throughput!)
        let conc_puts = 200usize;
        let t = Instant::now();
        let mut futs = Vec::with_capacity(conc_puts);
        for i in 0..conc_puts {
            let mut c = f_cli.clone();
            futs.push(tokio::spawn(async move {
                c.put(format!("/bench/cp-{i}"), "val-payload", None).await.unwrap();
            }));
        }
        for f in futs { f.await.unwrap(); }
        let dt = t.elapsed();
        println!(
            "[12] 3-Node 200 conc Put(pool):  {:?} ({:.0} ops/s)",
            dt,
            conc_puts as f64 / dt.as_secs_f64()
        );

        // 3c. 200 concurrent linearizable Range via reused Follower client!
        let conc_reads = 200usize;
        let t = Instant::now();
        let mut futs = Vec::with_capacity(conc_reads);
        for _ in 0..conc_reads {
            let mut c = f_cli.clone();
            futs.push(tokio::spawn(async move {
                let r = c.get("/bench/k", None).await.unwrap();
                assert_eq!(r.kvs().len(), 1);
            }));
        }
        for f in futs { f.await.unwrap(); }
        let dt = t.elapsed();
        println!(
            "[13] 3-Node 200 conc Range(flw): {:?} ({:.0} ops/s)",
            dt,
            conc_reads as f64 / dt.as_secs_f64()
        );

        drop(f_cli);
        for s in servers {
            s.shutdown().await;
        }
    }

    // 4. 100,000-key Order-Statistic B-Tree scalability benchmark (strict O(log N) inserts, counts, and limits!)
    {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig { data_dir: dir.path().to_path_buf(), ..ServerConfig::default() };
        let (store, meta) = RedbStore::open(&cfg.data_dir, Some(1), Some(1)).unwrap();
        let sm = RetcdStateMachine::open(&cfg, Arc::new(store), meta, Arc::new(RetcdMetrics::new())).unwrap();

        let entries: Vec<LogEntry> = (0..100_000u64)
            .map(|i| LogEntry {
                index: i + 1,
                term: 1,
                command: Command::Put(PutRequest {
                    key: Bytes::from(format!("/big/k-{:06}", (i.wrapping_mul(2654435761)) % 100_000)),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                }),
            })
            .collect();
        let t_load = Instant::now();
        sm.apply_batch(&entries);
        println!(
            "[14] 100k random-key OsBTree load: {:?} ({:.0} ops/s)",
            t_load.elapsed(),
            100_000.0 / t_load.elapsed().as_secs_f64()
        );

        let req_cnt = RangeRequest {
            key: Bytes::from_static(b"/big/k-010000"),
            range_end: Bytes::from_static(b"/big/k-090000"),
            count_only: true,
            ..Default::default()
        };
        let iters = 2_000;
        let t = Instant::now();
        for _ in 0..iters {
            let r = sm.range(&req_cnt).unwrap();
            assert!(r.count > 0);
        }
        let dt = t.elapsed();
        println!(
            "[15] 100k-key Range count_only:   {:.2} us/op ({:.0} ops/s)",
            dt.as_secs_f64() * 1e6 / iters as f64,
            iters as f64 / dt.as_secs_f64()
        );
    }

    // 5. Standalone Segmented WAL 200 concurrent Puts throughput
    {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        let srv = RetcdServer::start(cfg).await.unwrap();
        let cli = Client::connect([srv.endpoint_url()], None).await.unwrap();
        let n = 200usize;
        let t = Instant::now();
        let mut futs = Vec::with_capacity(n);
        for i in 0..n {
            let mut c = cli.clone();
            futs.push(tokio::spawn(async move {
                c.put(format!("/sa/k-{i}"), "val", None).await.unwrap();
            }));
        }
        for f in futs { f.await.unwrap(); }
        let dt = t.elapsed();
        println!(
            "[16] Standalone WAL 200 conc Put: {:?} ({:.0} ops/s)",
            dt,
            n as f64 / dt.as_secs_f64()
        );
        drop(cli);
        srv.shutdown().await;
    }

    println!("=================================================\n");
}
