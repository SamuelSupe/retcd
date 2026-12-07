use std::time::Duration;

use etcd_client::{Client, GetOptions, LeaseTimeToLiveOptions, PutOptions, WatchOptions};
use retcd::{RetcdServer, ServerConfig};
use tempfile::TempDir;

#[tokio::test]
async fn persistence_recovery_kv_history_compact_and_leases() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().to_path_buf();

    // --- Phase 1: Boot, write KV history, compact, grant leases, then gracefully shutdown ---
    let (cluster_id, member_id, rev_v2, rev_final, short_lease_id, long_lease_id) = {
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: data_dir.clone(),
            lease_check_interval_ms: 50,
            min_restart_grace_ttl_secs: 2,
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        let server = RetcdServer::start(cfg).await.unwrap();
        let mut client = Client::connect([server.endpoint_url()], None).await.unwrap();

        let p1 = client.put("/cfg/app", "v1", None).await.unwrap();
        let hdr = p1.header().unwrap();
        let cluster_id = hdr.cluster_id();
        let member_id = hdr.member_id();

        let rev_v2 = client
            .put("/cfg/app", "v2", None)
            .await
            .unwrap()
            .header()
            .unwrap()
            .revision();
        let _rev_v3 = client
            .put("/cfg/app", "v3", None)
            .await
            .unwrap()
            .header()
            .unwrap()
            .revision();

        // Compact at rev_v2
        client.compact(rev_v2, None).await.unwrap();

        // Grant a short 2s lease and a long 300s lease
        let short_lease_id = client.lease_grant(2, None).await.unwrap().id();
        client
            .put(
                "/svc/short",
                "ep-short",
                Some(PutOptions::new().with_lease(short_lease_id)),
            )
            .await
            .unwrap();

        let long_lease_id = client.lease_grant(300, None).await.unwrap().id();
        let rev_final = client
            .put(
                "/svc/long",
                "ep-long",
                Some(PutOptions::new().with_lease(long_lease_id)),
            )
            .await
            .unwrap()
            .header()
            .unwrap()
            .revision();

        server.shutdown().await;
        (
            cluster_id,
            member_id,
            rev_v2,
            rev_final,
            short_lease_id,
            long_lease_id,
        )
    };

    // --- Phase 2: Restart on the exact same data_dir and verify full recovery ---
    let cfg2 = ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: data_dir.clone(),
        lease_check_interval_ms: 50,
        min_restart_grace_ttl_secs: 2,
        auto_compaction_retention_revisions: 0,
        ..ServerConfig::default()
    };
    let server2 = RetcdServer::start(cfg2).await.unwrap();
    let mut client2 = Client::connect([server2.endpoint_url()], None).await.unwrap();

    // Cluster/member IDs and current revision preserved
    let resp = client2.get("/cfg/app", None).await.unwrap();
    let hdr2 = resp.header().unwrap();
    assert_eq!(hdr2.cluster_id(), cluster_id);
    assert_eq!(hdr2.member_id(), member_id);
    assert_eq!(hdr2.revision(), rev_final);
    assert_eq!(resp.kvs().len(), 1);
    assert_eq!(resp.kvs()[0].value(), b"v3");
    assert_eq!(resp.kvs()[0].version(), 3);

    // Historical revision at rev_v2 preserved, while rev_v2 - 1 remains compacted
    let hist_v2 = client2
        .get("/cfg/app", Some(GetOptions::new().with_revision(rev_v2)))
        .await
        .unwrap();
    assert_eq!(hist_v2.kvs()[0].value(), b"v2");

    assert!(
        client2
            .get("/cfg/app", Some(GetOptions::new().with_revision(rev_v2 - 1)))
            .await
            .is_err()
    );

    // Long lease recovered with its attached key intact
    let long_ttl = client2
        .lease_time_to_live(
            long_lease_id,
            Some(LeaseTimeToLiveOptions::new().with_keys()),
        )
        .await
        .unwrap();
    assert_eq!(long_ttl.granted_ttl(), 300);
    assert!(long_ttl.ttl() > 250);
    assert_eq!(long_ttl.keys().len(), 1);
    assert_eq!(long_ttl.keys()[0], b"/svc/long");

    // Short lease recovered and expires automatically after grace window (~2s), firing Watch DELETE
    let mut watch_stream = client2
        .watch("/svc/short", Some(WatchOptions::new().with_prev_key()))
        .await
        .unwrap();

    let ev_msg = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let m = watch_stream.message().await.unwrap().unwrap();
            if !m.events().is_empty() {
                return m;
            }
        }
    })
    .await
    .expect("recovered short lease should expire and emit watch delete");
    assert_eq!(ev_msg.events()[0].kv().unwrap().key(), b"/svc/short");
    assert_eq!(ev_msg.events()[0].prev_kv().unwrap().value(), b"ep-short");

    let short_ttl_after = client2
        .lease_time_to_live(short_lease_id, None)
        .await
        .unwrap();
    assert_eq!(short_ttl_after.ttl(), -1);

    server2.shutdown().await;
}
