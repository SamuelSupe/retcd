use std::time::Duration;

use etcd_client::{
    Client, CompactionOptions, Compare, CompareOp, DeleteOptions, EventType, GetOptions,
    LeaseGrantOptions, LeaseTimeToLiveOptions, PutOptions, SortOrder, SortTarget, Txn, TxnOp,
    WatchFilterType, WatchOptions,
};
use retcd::{RetcdServer, RunningServer, ServerConfig};
use tempfile::TempDir;

async fn start_test_server() -> (TempDir, RunningServer, Client) {
    let dir = TempDir::new().expect("tempdir");
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir.path().to_path_buf(),
        lease_check_interval_ms: 50,
        auto_compaction_retention_revisions: 0, // disabled for explicit history/compact tests
        ..ServerConfig::default()
    };
    let server = RetcdServer::start(cfg).await.expect("start server");
    let client = Client::connect([server.endpoint_url()], None)
        .await
        .expect("connect etcd-client");
    (dir, server, client)
}

#[tokio::test]
async fn kv_crud_range_sort_limit_filters() {
    let (_dir, server, mut client) = start_test_server().await;

    // Put with prev_kv
    let p1 = client.put("/svc/b", "val-b", None).await.unwrap();
    let rev_b = p1.header().unwrap().revision();
    assert!(rev_b >= 2);

    let p2 = client
        .put("/svc/a", "val-a", Some(PutOptions::new().with_prev_key()))
        .await
        .unwrap();
    assert!(p2.prev_key().is_none());

    let p3 = client.put("/svc/c", "val-c", None).await.unwrap();
    let rev_c = p3.header().unwrap().revision();

    // Update /svc/a with prev_kv + ignore_value check
    let p4 = client
        .put(
            "/svc/a",
            "val-a-v2",
            Some(PutOptions::new().with_prev_key()),
        )
        .await
        .unwrap();
    let prev = p4.prev_key().expect("prev_kv expected");
    assert_eq!(prev.value(), b"val-a");
    assert_eq!(prev.version(), 1);

    let _ = client
        .put("/svc/a", "", Some(PutOptions::new().with_ignore_value()))
        .await
        .unwrap();
    let got_a = client.get("/svc/a", None).await.unwrap();
    assert_eq!(got_a.kvs().len(), 1);
    assert_eq!(got_a.kvs()[0].value(), b"val-a-v2");
    assert_eq!(got_a.kvs()[0].version(), 3);

    // Prefix query + sort + limit + more
    let desc = client
        .get(
            "/svc/",
            Some(
                GetOptions::new()
                    .with_prefix()
                    .with_sort(SortTarget::Key, SortOrder::Descend)
                    .with_limit(2),
            ),
        )
        .await
        .unwrap();
    assert_eq!(desc.count(), 3);
    assert!(desc.more());
    assert_eq!(desc.kvs().len(), 2);
    assert_eq!(desc.kvs()[0].key(), b"/svc/c");
    assert_eq!(desc.kvs()[1].key(), b"/svc/b");

    // count_only & keys_only
    let cnt = client
        .get(
            "/svc/",
            Some(GetOptions::new().with_prefix().with_count_only()),
        )
        .await
        .unwrap();
    assert_eq!(cnt.count(), 3);
    assert!(cnt.kvs().is_empty());

    let ko = client
        .get(
            "/svc/",
            Some(GetOptions::new().with_prefix().with_keys_only()),
        )
        .await
        .unwrap();
    assert_eq!(ko.kvs().len(), 3);
    assert!(ko.kvs().iter().all(|kv| kv.value().is_empty()));

    // All keys query
    let all = client
        .get("", Some(GetOptions::new().with_all_keys()))
        .await
        .unwrap();
    assert_eq!(all.count(), 3);

    // Historical revision query (at rev_c, /svc/a still had "val-a")
    let hist = client
        .get("/svc/a", Some(GetOptions::new().with_revision(rev_c)))
        .await
        .unwrap();
    assert_eq!(hist.kvs()[0].value(), b"val-a");

    // Delete with prefix and prev_kv
    let del = client
        .delete(
            "/svc/",
            Some(DeleteOptions::new().with_prefix().with_prev_key()),
        )
        .await
        .unwrap();
    assert_eq!(del.deleted(), 3);
    assert_eq!(del.prev_kvs().len(), 3);

    // Delete again matches 0 keys -> revision must NOT increment
    let rev_before = del.header().unwrap().revision();
    let del2 = client
        .delete("/svc/", Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
    assert_eq!(del2.deleted(), 0);
    assert_eq!(del2.header().unwrap().revision(), rev_before);

    server.shutdown().await;
}

#[tokio::test]
async fn mvcc_compact_and_revision_errors() {
    let (_dir, server, mut client) = start_test_server().await;

    let r1 = client.put("k", "v1", None).await.unwrap().header().unwrap().revision();
    let r2 = client.put("k", "v2", None).await.unwrap().header().unwrap().revision();
    let r3 = client.put("k", "v3", None).await.unwrap().header().unwrap().revision();

    // Compact at r2 (physical)
    client
        .compact(r2, Some(CompactionOptions::new().with_physical()))
        .await
        .unwrap();

    // Reading at r1 (< compacted_revision) must fail
    let err = client
        .get("k", Some(GetOptions::new().with_revision(r1)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("compacted"),
        "expected compacted error, got: {err}"
    );

    // Reading at r2 still succeeds and yields v2
    let at_r2 = client
        .get("k", Some(GetOptions::new().with_revision(r2)))
        .await
        .unwrap();
    assert_eq!(at_r2.kvs()[0].value(), b"v2");

    // Reading future revision fails
    let future_err = client
        .get("k", Some(GetOptions::new().with_revision(r3 + 100)))
        .await
        .unwrap_err();
    assert!(
        future_err.to_string().contains("future"),
        "expected future revision error, got: {future_err}"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn txn_cas_lock_semantics_and_duplicate_key_check() {
    let (_dir, server, mut client) = start_test_server().await;

    // Acquire lock: CreateRevision == 0 -> Put owner1
    let txn1 = Txn::new()
        .when([Compare::create_revision("/lock/job", CompareOp::Equal, 0)])
        .and_then([TxnOp::put("/lock/job", "owner1", None)])
        .or_else([TxnOp::get("/lock/job", None)]);
    let resp1 = client.txn(txn1).await.unwrap();
    assert!(resp1.succeeded());

    // Second contender fails and reads owner1 in failure branch
    let txn2 = Txn::new()
        .when([Compare::create_revision("/lock/job", CompareOp::Equal, 0)])
        .and_then([TxnOp::put("/lock/job", "owner2", None)])
        .or_else([TxnOp::get("/lock/job", None)]);
    let resp2 = client.txn(txn2).await.unwrap();
    assert!(!resp2.succeeded());
    let op_resps = resp2.op_responses();
    assert_eq!(op_resps.len(), 1);
    match &op_resps[0] {
        etcd_client::TxnOpResponse::Get(r) => {
            assert_eq!(r.kvs()[0].value(), b"owner1");
        }
        other => panic!("expected Get response, got {other:?}"),
    }

    // Duplicate Put key in same Txn branch must be rejected
    let dup_txn = Txn::new().and_then([
        TxnOp::put("/dup", "1", None),
        TxnOp::put("/dup", "2", None),
    ]);
    let err = client.txn(dup_txn).await.unwrap_err();
    assert!(
        err.to_string().contains("duplicate key"),
        "expected duplicate key error, got: {err}"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn lease_grant_keepalive_ttl_revoke_and_auto_expiry() {
    let (_dir, server, mut client) = start_test_server().await;

    // 1. Grant + Put + KeepAlive + TimeToLive + Leases
    let lease = client
        .lease_grant(2, Some(LeaseGrantOptions::new()))
        .await
        .unwrap();
    let lid = lease.id();
    assert!(lid > 0);

    client
        .put(
            "/services/api/node1",
            "10.0.0.1:8080",
            Some(PutOptions::new().with_lease(lid)),
        )
        .await
        .unwrap();

    let ttl = client
        .lease_time_to_live(lid, Some(LeaseTimeToLiveOptions::new().with_keys()))
        .await
        .unwrap();
    assert_eq!(ttl.granted_ttl(), 2);
    assert!(ttl.ttl() >= 1 && ttl.ttl() <= 2);
    assert_eq!(ttl.keys().len(), 1);
    assert_eq!(ttl.keys()[0], b"/services/api/node1");

    let list = client.leases().await.unwrap();
    assert!(list.leases().iter().any(|l| l.id() == lid));

    // KeepAlive stream keeps lease alive past its original 2s TTL
    let (mut keeper, mut ka_stream) = client.lease_keep_alive(lid).await.unwrap();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(800)).await;
        keeper.keep_alive().await.unwrap();
        let resp = ka_stream.message().await.unwrap().expect("ka response");
        assert_eq!(resp.id(), lid);
        assert_eq!(resp.ttl(), 2);
    }

    // Key is still present after 2.4s thanks to KeepAlive
    let alive = client.get("/services/api/node1", None).await.unwrap();
    assert_eq!(alive.kvs().len(), 1);

    // Watch prefix for automatic DELETE on expiry
    let mut watch_stream = client
        .watch(
            "/services/api/",
            Some(WatchOptions::new().with_prefix().with_prev_key()),
        )
        .await
        .unwrap();

    // Stop keep-alive and wait for automatic expiration (~2s)
    drop(keeper);
    let del_ev = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let msg = watch_stream.message().await.unwrap().expect("watch msg");
            if !msg.events().is_empty() {
                return msg;
            }
        }
    })
    .await
    .expect("timed out waiting for lease expiry delete watch event");

    assert_eq!(del_ev.events().len(), 1);
    assert_eq!(del_ev.events()[0].event_type(), EventType::Delete);
    assert_eq!(del_ev.events()[0].kv().unwrap().key(), b"/services/api/node1");
    assert_eq!(
        del_ev.events()[0].prev_kv().unwrap().value(),
        b"10.0.0.1:8080"
    );

    // Expired lease TimeToLive returns -1
    let dead_ttl = client.lease_time_to_live(lid, None).await.unwrap();
    assert_eq!(dead_ttl.ttl(), -1);

    // 2. Explicit revoke deletes attached key immediately
    let l2 = client.lease_grant(30, None).await.unwrap().id();
    client
        .put(
            "/services/api/node2",
            "10.0.0.2:8080",
            Some(PutOptions::new().with_lease(l2)),
        )
        .await
        .unwrap();
    client.lease_revoke(l2).await.unwrap();
    let after_revoke = client.get("/services/api/node2", None).await.unwrap();
    assert!(after_revoke.kvs().is_empty());

    server.shutdown().await;
}

#[tokio::test]
async fn watch_history_replay_filters_progress_and_compaction_cancel() {
    let (_dir, server, mut client) = start_test_server().await;

    let r1 = client.put("/w/1", "a", None).await.unwrap().header().unwrap().revision();
    let _r2 = client.put("/w/2", "b", None).await.unwrap().header().unwrap().revision();
    let _r3 = client.delete("/w/1", None).await.unwrap().header().unwrap().revision();

    // Historical replay starting at r1 with prev_kv and seamless transition to live event
    let mut stream = client
        .watch(
            "/w/",
            Some(
                WatchOptions::new()
                    .with_prefix()
                    .with_start_revision(r1)
                    .with_prev_key(),
            ),
        )
        .await
        .unwrap();

    // Put a live event while/after catch-up runs
    client.put("/w/3", "c", None).await.unwrap();

    let mut seen = Vec::new();
    let mut active_watch_id = 0i64;
    tokio::time::timeout(Duration::from_secs(3), async {
        while seen.len() < 4 {
            let msg = stream.message().await.unwrap().expect("watch msg");
            if msg.created() {
                active_watch_id = msg.watch_id();
            }
            for ev in msg.events() {
                seen.push((
                    ev.event_type(),
                    ev.kv().unwrap().key().to_vec(),
                    ev.prev_kv().map(|p| p.value().to_vec()),
                ));
            }
        }
    })
    .await
    .expect("receive all 4 replayed + live watch events");

    assert_eq!(seen[0].0, EventType::Put);
    assert_eq!(seen[0].1, b"/w/1");
    assert_eq!(seen[1].0, EventType::Put);
    assert_eq!(seen[1].1, b"/w/2");
    assert_eq!(seen[2].0, EventType::Delete);
    assert_eq!(seen[2].1, b"/w/1");
    assert_eq!(seen[2].2.as_deref(), Some(b"a".as_slice()));
    assert_eq!(seen[3].0, EventType::Put);
    assert_eq!(seen[3].1, b"/w/3");

    // Request progress
    stream.request_progress().await.unwrap();
    let prog = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let msg = stream.message().await.unwrap().expect("progress msg");
            if msg.events().is_empty() && !msg.created() && !msg.canceled() {
                return msg;
            }
        }
    })
    .await
    .expect("progress response");
    assert!(prog.header().unwrap().revision() >= r1 + 3);

    stream.cancel(active_watch_id).await.unwrap();

    // Filter NOPUT test
    let mut filt_stream = client
        .watch(
            "/f/",
            Some(
                WatchOptions::new()
                    .with_prefix()
                    .with_filters([WatchFilterType::NoPut]),
            ),
        )
        .await
        .unwrap();
    client.put("/f/x", "1", None).await.unwrap();
    client.delete("/f/x", None).await.unwrap();
    let filt_msg = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let m = filt_stream.message().await.unwrap().unwrap();
            if !m.events().is_empty() {
                return m;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(filt_msg.events().len(), 1);
    assert_eq!(filt_msg.events()[0].event_type(), EventType::Delete);

    // Compact and verify watch starting before compact_revision is canceled with compact_revision
    let cur_rev = client.put("/w/4", "d", None).await.unwrap().header().unwrap().revision();
    client.compact(cur_rev, None).await.unwrap();

    let mut comp_stream = client
        .watch(
            "/w/",
            Some(WatchOptions::new().with_prefix().with_start_revision(r1)),
        )
        .await
        .unwrap();
    let cancel_msg = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let m = comp_stream.message().await.unwrap().unwrap();
            if m.canceled() {
                return m;
            }
        }
    })
    .await
    .expect("compacted watch cancel response");
    assert_eq!(cancel_msg.compact_revision(), cur_rev);

    server.shutdown().await;
}

#[tokio::test]
async fn group_commit_high_concurrency_consistency() {
    let (_dir, server, mut client) = start_test_server().await;
    let endpoint = server.endpoint_url();

    let mut handles = Vec::new();
    for i in 0..80 {
        let ep = endpoint.clone();
        handles.push(tokio::spawn(async move {
            let mut c = Client::connect([ep], None).await.unwrap();
            let resp = c
                .put(format!("/gc/key-{i:03}"), format!("val-{i}"), None)
                .await
                .unwrap();
            resp.header().unwrap().revision()
        }));
    }

    let mut revs = Vec::new();
    for h in handles {
        revs.push(h.await.unwrap());
    }
    revs.sort_unstable();
    revs.dedup();
    // Every single concurrent Put got its own distinct monotonically increasing revision!
    assert_eq!(revs.len(), 80);

    let all = client
        .get("/gc/", Some(GetOptions::new().with_prefix()))
        .await
        .unwrap();
    assert_eq!(all.count(), 80);

    let m = server.metrics().snapshot();
    assert!(m.commands_committed >= 80);
    // Group Commit should have coalesced concurrent writes into fewer batches than total commands
    assert!(
        m.batches_committed < m.commands_committed,
        "expected group commit batching: batches={} commands={}",
        m.batches_committed,
        m.commands_committed
    );

    server.shutdown().await;
}

#[tokio::test]
async fn maintenance_and_cluster_endpoints() {
    let (_dir, server, mut client) = start_test_server().await;

    client.put("/m/k", "v", None).await.unwrap();

    let status = client.status().await.unwrap();
    assert_eq!(status.version(), "3.5.17");
    assert!(status.db_size() > 0);
    assert!(status.leader() > 0);

    let members = client.member_list().await.unwrap();
    assert_eq!(members.members().len(), 1);
    assert_eq!(members.members()[0].id(), status.leader());

    let hkv = client.hash_kv(0).await.unwrap();
    assert!(hkv.hash() != 0);

    client.defragment().await.unwrap();

    let mut snap_stream = client.snapshot().await.unwrap();
    let mut total_bytes = 0usize;
    while let Some(chunk) = snap_stream.message().await.unwrap() {
        total_bytes += chunk.blob().len();
    }
    assert!(total_bytes > 0);

    server.shutdown().await;
}
