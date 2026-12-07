use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use etcd_client::{
    Client, Compare, CompareOp, GetOptions, MemberAddOptions, PutOptions, Txn, TxnOp, WatchOptions,
};
use retcd::{RetcdServer, RunningServer, ServerConfig};
use tempfile::TempDir;

fn free_addr() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().expect("local addr")
}

struct TestClusterNode {
    id: u64,
    _dir: TempDir,
    server: RunningServer,
}

async fn start_3node_cluster(
    snapshot_logs_since_last: u64,
    max_in_snapshot_log_to_keep: u64,
) -> Vec<TestClusterNode> {
    let peer_addrs = [free_addr(), free_addr(), free_addr()];
    let initial_cluster: Vec<String> = peer_addrs
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{}=http://{a}", i + 1))
        .collect();

    let mut nodes = Vec::new();
    for (i, &peer_addr) in peer_addrs.iter().enumerate() {
        let id = (i + 1) as u64;
        let dir = TempDir::new().expect("tempdir");
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            name: format!("node-{id}"),
            cluster_id: Some(4242),
            member_id: Some(id),
            peer_listen_addr: Some(peer_addr),
            initial_cluster: initial_cluster.clone(),
            raft_heartbeat_interval_ms: 80,
            raft_election_timeout_min_ms: 250,
            raft_election_timeout_max_ms: 500,
            raft_snapshot_logs_since_last: snapshot_logs_since_last,
            raft_max_in_snapshot_log_to_keep: max_in_snapshot_log_to_keep,
            lease_check_interval_ms: 80,
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        let server = RetcdServer::start(cfg).await.expect("start raft node");
        nodes.push(TestClusterNode {
            id,
            _dir: dir,
            server,
        });
    }

    // Wait for a stable leader and replicated membership across all 3 nodes.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if nodes.iter().any(|n| n.server.is_leader()) {
            let leaders: Vec<u64> = nodes.iter().map(|n| n.server.engine().cluster_status().leader_id).collect();
            let all_members_synced = nodes.iter().all(|n| n.server.engine().members().len() == 3);
            if leaders[0] != 0 && leaders.iter().all(|&l| l == leaders[0]) && all_members_synced {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 3-node cluster leader election"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    nodes
}

#[tokio::test]
async fn cluster_3node_replication_follower_forwarding_and_failover() {
    let mut nodes = start_3node_cluster(5000, 1000).await;

    let leader_idx = nodes.iter().position(|n| n.server.is_leader()).unwrap();
    let follower1_idx = (leader_idx + 1) % 3;
    let follower2_idx = (leader_idx + 2) % 3;

    let leader_cli = Client::connect([nodes[leader_idx].server.endpoint_url()], None)
        .await
        .unwrap();
    let mut f1_cli = Client::connect([nodes[follower1_idx].server.endpoint_url()], None)
        .await
        .unwrap();
    let mut f2_cli = Client::connect([nodes[follower2_idx].server.endpoint_url()], None)
        .await
        .unwrap();

    // 1. MemberList returns all 3 voters
    let ml = f1_cli.member_list().await.unwrap();
    assert_eq!(ml.members().len(), 3);
    assert!(ml.members().iter().all(|m| !m.is_learner()));

    // 2. Watch on Follower 2 while writing via Follower 1 (transparent Follower -> Leader write forwarding!)
    let mut f2_watch = f2_cli
        .watch("/cluster/", Some(WatchOptions::new().with_prefix()))
        .await
        .unwrap();
    // Wait for watcher creation acknowledgement before issuing writes.
    let created = f2_watch.message().await.unwrap().expect("created resp");
    assert!(created.created());

    // Put via Follower 1
    f1_cli.put("/cluster/k1", "from-follower1", None).await.unwrap();

    // Txn via Follower 1
    let txn = Txn::new()
        .when([Compare::create_revision("/cluster/lock", CompareOp::Equal, 0)])
        .and_then([TxnOp::put("/cluster/lock", "holder-1", None)]);
    assert!(f1_cli.txn(txn).await.unwrap().succeeded());

    // LeaseGrant + Put + KeepAlive via Follower 1
    let lid = f1_cli.lease_grant(3, None).await.unwrap().id();
    f1_cli
        .put(
            "/cluster/ephemeral",
            "alive",
            Some(PutOptions::new().with_lease(lid)),
        )
        .await
        .unwrap();
    let (mut keeper, mut ka_stream) = f1_cli.lease_keep_alive(lid).await.unwrap();
    keeper.keep_alive().await.unwrap();
    let ka_resp = ka_stream.message().await.unwrap().expect("ka resp");
    assert_eq!(ka_resp.ttl(), 3);
    drop(keeper);

    // 3. Linearizable read on Follower 2 immediately sees writes
    let got = f2_cli.get("/cluster/k1", None).await.unwrap();
    assert_eq!(got.kvs().len(), 1);
    assert_eq!(got.kvs()[0].value(), b"from-follower1");

    // Verify Follower 2's Watch stream received the replicated events
    let mut watched_keys = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while watched_keys.len() < 3 {
            let msg = f2_watch.message().await.unwrap().unwrap();
            for ev in msg.events() {
                watched_keys.push(ev.kv().unwrap().key().to_vec());
            }
        }
    })
    .await
    .expect("follower watch should receive replicated events");
    assert!(watched_keys.contains(&b"/cluster/k1".to_vec()));
    assert!(watched_keys.contains(&b"/cluster/lock".to_vec()));
    assert!(watched_keys.contains(&b"/cluster/ephemeral".to_vec()));

    // 4. Leader Failover: shut down current leader and verify remaining 2 nodes elect a new leader
    let old_leader_id = nodes[leader_idx].id;
    drop(leader_cli);
    let old_leader = nodes.remove(leader_idx);
    old_leader.server.shutdown().await;

    let failover_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let new_leader = nodes.iter().find(|n| n.server.is_leader()).map(|n| n.id);
        if let Some(lid) = new_leader
            && lid != old_leader_id
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < failover_deadline,
            "timed out waiting for new leader after failover"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Write & read on surviving nodes after failover
    let mut surviving_cli = Client::connect([nodes[0].server.endpoint_url()], None)
        .await
        .unwrap();
    surviving_cli
        .put("/cluster/after-failover", "ok", None)
        .await
        .unwrap();

    let all = surviving_cli
        .get("/cluster/", Some(GetOptions::new().with_prefix()))
        .await
        .unwrap();
    assert!(all.kvs().iter().any(|kv| kv.key() == b"/cluster/k1"));
    assert!(all
        .kvs()
        .iter()
        .any(|kv| kv.key() == b"/cluster/after-failover"));

    for n in nodes {
        n.server.shutdown().await;
    }
}

#[tokio::test]
async fn cluster_move_leader_dynamic_membership_and_streaming_snapshot() {
    // Low snapshot threshold (20 logs) + small log retention (5 logs) forces Snapshot + log purge!
    let nodes = start_3node_cluster(20, 5).await;

    let initial_leader_idx = nodes.iter().position(|n| n.server.is_leader()).unwrap();
    let target_idx = (initial_leader_idx + 1) % 3;
    let target_id = nodes[target_idx].id;

    // 1. MoveLeader (called via a Follower to verify admin forwarding too!)
    let caller_idx = (initial_leader_idx + 2) % 3;
    let mut cli = Client::connect([nodes[caller_idx].server.endpoint_url()], None)
        .await
        .unwrap();

    cli.move_leader(target_id).await.unwrap();

    let transfer_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        if nodes[target_idx].server.is_leader() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < transfer_deadline,
            "timed out waiting for leadership transfer to node {target_id}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(nodes[target_idx].server.is_leader());

    // 2. Write 55 keys so Leader builds a Raft snapshot and purges older logs
    for i in 0..55 {
        cli.put(format!("/snap/k-{i:03}"), format!("val-{i}"), None)
            .await
            .unwrap();
    }
    // Give snapshot builder + log purger a brief moment to complete
    tokio::time::sleep(Duration::from_millis(300)).await;

    // 3. Dynamic MemberAdd (Learner) + Node 4 join via streaming Full Snapshot!
    let node4_peer_addr = free_addr();
    let node4_peer_url = format!("http://{node4_peer_addr}");
    let add_resp = cli
        .member_add(
            [node4_peer_url.clone()],
            Some(MemberAddOptions::new().with_is_learner()),
        )
        .await
        .unwrap();
    let added = add_resp.member().expect("added member");
    let node4_id = added.id();
    assert!(added.is_learner());
    let ml_after_add = cli.member_list().await.unwrap();
    assert_eq!(ml_after_add.members().len(), 4);

    // Boot Node 4 joining existing cluster (empty initial_cluster)
    let dir4 = TempDir::new().unwrap();
    let cfg4 = ServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir4.path().to_path_buf(),
        name: "node-4".to_string(),
        cluster_id: Some(4242),
        member_id: Some(node4_id),
        peer_listen_addr: Some(node4_peer_addr),
        initial_cluster: Vec::new(),
        raft_heartbeat_interval_ms: 80,
        raft_election_timeout_min_ms: 250,
        raft_election_timeout_max_ms: 500,
        auto_compaction_retention_revisions: 0,
        ..ServerConfig::default()
    };
    let server4 = RetcdServer::start(cfg4).await.unwrap();
    let mut node4_cli = Client::connect([server4.endpoint_url()], None)
        .await
        .unwrap();

    // Verify Node 4 catches up ALL 55 keys via streaming Full Snapshot + log tail (serializable local read!)
    let catchup_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let local_res = node4_cli
            .get(
                "/snap/",
                Some(GetOptions::new().with_prefix().with_serializable()),
            )
            .await;
        if let Ok(r) = local_res
            && r.count() == 55
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < catchup_deadline,
            "timed out waiting for Node 4 to catch up 55 keys via snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Verify StatusResponse.is_learner accurately reports `true` while Node 4 is a Learner!
    assert!(node4_cli.status().await.unwrap().is_learner());

    // 4. MemberPromote: promote Node 4 from learner to voter
    let promote_resp = cli.member_promote(node4_id).await.unwrap();
    assert_eq!(promote_resp.members().len(), 4);
    assert!(
        promote_resp
            .members()
            .iter()
            .find(|m| m.id() == node4_id)
            .is_some_and(|m| !m.is_learner())
    );
    let prom_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while node4_cli.status().await.unwrap().is_learner() {
        assert!(tokio::time::Instant::now() < prom_deadline, "node 4 remained learner after promote");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // 5. MemberUpdate: update Node 4's peer URL metadata
    let upd_resp = cli
        .member_update(node4_id, [node4_peer_url.clone()])
        .await
        .unwrap();
    assert_eq!(upd_resp.members().len(), 4);

    // 6. MemberRemove: cleanly remove Node 4 back to 3 members
    let rem_resp = cli.member_remove(node4_id).await.unwrap();
    assert_eq!(rem_resp.members().len(), 3);
    assert!(!rem_resp.members().iter().any(|m| m.id() == node4_id));

    server4.shutdown().await;
    for n in nodes {
        n.server.shutdown().await;
    }
}

/// Verifies symmetric cold-cluster bootstrap when lowest member (node 1) is offline,
/// `LinearizableReadMode::ReadIndex`, and live `client_urls` propagation in `MemberList`.
#[tokio::test]
async fn cluster_asymmetric_bootstrap_read_index_and_client_urls() {
    use retcd::config::LinearizableReadMode;

    let peer_addrs = [free_addr(), free_addr(), free_addr()];
    let initial_cluster: Vec<String> = peer_addrs
        .iter()
        .enumerate()
        .map(|(i, addr)| format!("{}=node-{}=http://{addr}", i + 1, i + 1))
        .collect();

    // Deliberately DO NOT start node 1! Boot only nodes 2 and 3 (2/3 majority) in `ReadIndex` mode.
    let mut dirs = Vec::new();
    let mut servers = Vec::new();
    for idx in [1usize, 2usize] {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            name: format!("node-{}", idx + 1),
            cluster_id: Some(9090),
            member_id: Some((idx + 1) as u64),
            peer_listen_addr: Some(peer_addrs[idx]),
            initial_cluster: initial_cluster.clone(),
            linearizable_read_mode: LinearizableReadMode::ReadIndex,
            raft_heartbeat_interval_ms: 60,
            raft_election_timeout_min_ms: 200,
            raft_election_timeout_max_ms: 400,
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        servers.push(RetcdServer::start(cfg).await.unwrap());
        dirs.push(dir);
    }

    // Nodes {2, 3} must self-initialize after the 600ms fallback and elect a leader!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !servers.iter().any(|s| s.is_leader()) {
        assert!(tokio::time::Instant::now() < deadline, "nodes {{2, 3}} failed to bootstrap without node 1");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let follower = servers.iter().find(|s| !s.is_leader()).unwrap();
    let mut cli = Client::connect([follower.endpoint_url()], None).await.unwrap();
    cli.put("/ri/k", "read-index-ok", None).await.unwrap();
    let got = cli.get("/ri/k", None).await.unwrap();
    assert_eq!(got.kvs()[0].value(), b"read-index-ok");

    // Wait briefly for `AnnounceClientUrls` to populate live `client_urls` on online nodes {2, 3}
    let url_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        let ml = cli.member_list().await.unwrap();
        let with_urls = ml.members().iter().filter(|m| !m.client_urls().is_empty()).count();
        if with_urls >= 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < url_deadline, "expected >= 2 online members to advertise client_urls");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(cli);
    for s in servers {
        s.shutdown().await;
    }
}

/// End-to-end verification of mTLS on BOTH client gRPC endpoints (`https://`) AND internal peer Raft links.
#[tokio::test]
async fn cluster_mtls_client_and_peer_replication() {
    use std::process::Command as SysCommand;
    use etcd_client::{ConnectOptions, Identity as EtcdIdentity, TlsOptions};

    let cert_dir = TempDir::new().unwrap();
    let ca_key = cert_dir.path().join("ca.key");
    let ca_pem = cert_dir.path().join("ca.pem");
    let srv_key = cert_dir.path().join("srv.key");
    let srv_csr = cert_dir.path().join("srv.csr");
    let srv_pem = cert_dir.path().join("srv.pem");
    let ext_cfg = cert_dir.path().join("ext.cnf");
    std::fs::write(&ext_cfg, "subjectAltName=DNS:localhost,IP:127.0.0.1\n").unwrap();

    assert!(SysCommand::new("openssl")
        .args(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout"])
        .arg(&ca_key).arg("-out").arg(&ca_pem)
        .args(["-days", "1", "-subj", "/CN=retcd-test-ca"])
        .status().unwrap().success());
    assert!(SysCommand::new("openssl")
        .args(["req", "-newkey", "rsa:2048", "-nodes", "-keyout"])
        .arg(&srv_key).arg("-out").arg(&srv_csr)
        .args(["-subj", "/CN=localhost"])
        .status().unwrap().success());
    assert!(SysCommand::new("openssl")
        .args(["x509", "-req", "-in"]).arg(&srv_csr)
        .arg("-CA").arg(&ca_pem).arg("-CAkey").arg(&ca_key)
        .args(["-CAcreateserial", "-out"]).arg(&srv_pem)
        .args(["-days", "1", "-extfile"]).arg(&ext_cfg)
        .status().unwrap().success());

    let peer_addrs = [free_addr(), free_addr()];
    let initial_cluster: Vec<String> = peer_addrs
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{}=tls-{}=https://localhost:{}", i + 1, i + 1, a.port()))
        .collect();

    let mut dirs = Vec::new();
    let mut servers = Vec::new();
    for (i, &pa) in peer_addrs.iter().enumerate() {
        let dir = TempDir::new().unwrap();
        let cfg = ServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            name: format!("tls-{}", i + 1),
            cluster_id: Some(5150),
            member_id: Some((i + 1) as u64),
            peer_listen_addr: Some(pa),
            initial_cluster: initial_cluster.clone(),
            tls_cert_path: Some(srv_pem.clone()),
            tls_key_path: Some(srv_key.clone()),
            tls_client_ca_path: Some(ca_pem.clone()),
            peer_tls_cert_path: Some(srv_pem.clone()),
            peer_tls_key_path: Some(srv_key.clone()),
            peer_tls_ca_path: Some(ca_pem.clone()),
            raft_heartbeat_interval_ms: 60,
            raft_election_timeout_min_ms: 200,
            raft_election_timeout_max_ms: 400,
            auto_compaction_retention_revisions: 0,
            ..ServerConfig::default()
        };
        servers.push(RetcdServer::start(cfg).await.unwrap());
        dirs.push(dir);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !servers.iter().any(|s| s.is_leader()) {
        assert!(tokio::time::Instant::now() < deadline, "mTLS 2-node cluster failed to elect leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let follower = servers.iter().find(|s| !s.is_leader()).unwrap();
    let tls_opt = TlsOptions::new()
        .ca_certificate(etcd_client::Certificate::from_pem(std::fs::read(&ca_pem).unwrap()))
        .identity(EtcdIdentity::from_pem(
            std::fs::read(&srv_pem).unwrap(),
            std::fs::read(&srv_key).unwrap(),
        ))
        .domain_name("localhost");
    let mut cli = Client::connect(
        [format!("https://localhost:{}", follower.addr().port())],
        Some(ConnectOptions::new().with_tls(tls_opt)),
    )
    .await
    .unwrap();

    cli.put("/mtls/secret", "encrypted-end-to-end", None).await.unwrap();
    let got = cli.get("/mtls/secret", None).await.unwrap();
    assert_eq!(got.kvs()[0].value(), b"encrypted-end-to-end");

    drop(cli);
    for s in servers {
        s.shutdown().await;
    }
}
