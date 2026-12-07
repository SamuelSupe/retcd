pub mod services;

use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch as tokio_watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing::{debug, info, warn};

use crate::config::{AutoCompactionMode, DEFAULT_MAX_RESPONSE_BYTES, ServerConfig};
use crate::consensus::{
    Command, ConsensusEngine, RetcdStateMachine, openraft_engine::OpenRaftEngine,
    standalone::StandaloneEngine,
};
use crate::error::{Result, RetcdError};
use crate::metrics::RetcdMetrics;
use crate::proto::etcdserverpb::{
    CompactionRequest, auth_server::AuthServer, cluster_server::ClusterServer,
    kv_server::KvServer, lease_server::LeaseServer, maintenance_server::MaintenanceServer,
    watch_server::WatchServer,
};
use crate::proto::healthpb::health_server::HealthServer;
use crate::server::services::EtcdServices;
use crate::storage::RedbStore;

const METRICS_MAX_CONNS: usize = 64;
const METRICS_IO_TIMEOUT: Duration = Duration::from_secs(5);

pub struct RunningServer {
    addr: SocketAddr,
    peer_addr: Option<SocketAddr>,
    metrics_addr: Option<SocketAddr>,
    engine: Arc<dyn ConsensusEngine>,
    metrics: Arc<RetcdMetrics>,
    shutdown_tx: tokio_watch::Sender<bool>,
    server_handle: JoinHandle<()>,
    bg_handles: Vec<JoinHandle<()>>,
}

impl RunningServer {
    pub fn addr(&self) -> SocketAddr { self.addr }
    pub fn peer_addr(&self) -> Option<SocketAddr> { self.peer_addr }
    pub fn metrics_addr(&self) -> Option<SocketAddr> { self.metrics_addr }
    pub fn endpoint_url(&self) -> String { format!("http://{}", self.addr) }
    pub fn member_id(&self) -> u64 { self.engine.cluster_status().member_id }
    pub fn is_leader(&self) -> bool { self.engine.is_leader() }
    pub fn metrics(&self) -> &Arc<RetcdMetrics> { &self.metrics }
    pub fn engine(&self) -> &Arc<dyn ConsensusEngine> { &self.engine }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        abort_after(self.server_handle, Duration::from_secs(1)).await;
        for h in self.bg_handles { abort_after(h, Duration::from_millis(500)).await; }
        self.engine.shutdown().await;
    }
}

async fn abort_after(mut h: JoinHandle<()>, dur: Duration) {
    if tokio::time::timeout(dur, &mut h).await.is_err() {
        h.abort();
        let _ = h.await;
    }
}

fn spawn_ticker<F, Fut>(interval: Duration, skip_first: bool, mut rx: tokio_watch::Receiver<bool>, mut f: F) -> JoinHandle<()>
where F: FnMut() -> Fut + Send + 'static, Fut: Future<Output = ()> + Send {
    tokio::spawn(async move {
        let mut t = tokio::time::interval(interval);
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        if skip_first { t.tick().await; }
        loop {
            tokio::select! {
                _ = t.tick() => f().await,
                _ = rx.changed() => if *rx.borrow() { break; },
            }
        }
    })
}

pub struct RetcdServer;

impl RetcdServer {
    pub async fn start(config: ServerConfig) -> Result<RunningServer> {
        let client_tls = config.client_server_tls()?;
        let (store, meta) = RedbStore::open(&config.data_dir, config.cluster_id, config.member_id)?;
        let metrics = Arc::new(RetcdMetrics::new());
        let sm = RetcdStateMachine::open(&config, Arc::new(store), meta, metrics.clone())?;

        let listener = TcpListener::bind(config.listen_addr).await?;
        let bound_addr = listener.local_addr()?;
        let client_urls = config.effective_client_urls(bound_addr);

        let (engine, standalone_ref, peer_addr): (Arc<dyn ConsensusEngine>, Option<Arc<StandaloneEngine>>, Option<SocketAddr>) =
            if let Some(pa) = config.peer_listen_addr {
                let members = config.parse_initial_cluster(meta.member_id, &client_urls)?;
                let re = OpenRaftEngine::start(&config, sm.clone(), pa, members, client_urls.clone()).await?;
                let p = re.peer_addr();
                (re, None, Some(p))
            } else {
                let se = StandaloneEngine::start(sm.clone(), config.max_batch_size)?;
                (se.clone(), Some(se), None)
            };

        let (shutdown_tx, shutdown_rx) = tokio_watch::channel(false);
        let hub = sm.watch_hub().clone();
        let mut bg_handles = vec![
            tokio::spawn({
                let (hub, rx) = (hub.clone(), shutdown_rx.clone());
                async move { hub.run_catchup_loop(rx).await }
            }),
            tokio::spawn({
                let (sm_bg, rx) = (sm.clone(), shutdown_rx.clone());
                async move { sm_bg.run_compaction_loop(rx).await }
            }),
        ];

        // Decouple high-fanout Watch delivery from the Raft apply loop via an async FIFO dispatch worker.
        if let Some(dispatch_rx) = hub.enable_async_dispatch() {
            let (hub_bg, rx) = (hub.clone(), shutdown_rx.clone());
            bg_handles.push(tokio::spawn(async move {
                hub_bg.run_dispatch_loop(dispatch_rx, rx).await;
            }));
        }

        // Periodic background `retcd.redb` durable checkpoint (keeps crash WAL replay bounded to ~2s of writes).
        if let Some(sync_dur) = config.db_sync_interval() {
            let (sm_sync, se_sync) = (sm.clone(), standalone_ref);
            bg_handles.push(spawn_ticker(sync_dur, true, shutdown_rx.clone(), move || {
                let (sm_sync, se_sync) = (sm_sync.clone(), se_sync.clone());
                async move {
                    let res = tokio::task::spawn_blocking(move || sm_sync.sync_durable_if_dirty()).await;
                    if let Ok(Ok(Some(synced_idx))) = res
                        && let Some(se) = se_sync
                    {
                        se.prune_wal_through(synced_idx);
                    }
                }
            }));
        }

        // Single batched Raft proposal per lease-expiry tick.
        let (eng, max_rev) = (engine.clone(), config.max_lease_revoke_per_tick.max(1));
        bg_handles.push(spawn_ticker(config.lease_check_interval(), false, shutdown_rx.clone(), move || {
            let eng = eng.clone();
            async move {
                if !eng.is_leader() { return; }
                let ids = eng.state_machine().collect_expired_leases(max_rev);
                if ids.len() == 1 {
                    let _ = eng.propose(Command::LeaseRevoke { id: ids[0] }).await;
                } else if !ids.is_empty() {
                    let _ = eng.propose(Command::LeaseRevokeBatch { ids }).await;
                }
            }
        }));

        // Dirty-only bounded lease checkpoints.
        if let Some(cp) = config.lease_checkpoint_interval() {
            let eng = engine.clone();
            bg_handles.push(spawn_ticker(cp, true, shutdown_rx.clone(), move || {
                let eng = eng.clone();
                async move {
                    if eng.is_leader() {
                        let updates = eng.state_machine().collect_dirty_lease_checkpoints(1024);
                        if !updates.is_empty() { let _ = eng.propose(Command::LeaseCheckpoint { updates }).await; }
                    }
                }
            }));
        }

        bg_handles.push(spawn_ticker(config.progress_notify_interval(), true, shutdown_rx.clone(), move || {
            let hub = hub.clone();
            async move { hub.broadcast_progress_notify() }
        }));

        // Auto-compaction supporting both `revision` and time-window `periodic` modes!
        match config.auto_compaction_mode {
            AutoCompactionMode::Revision if config.auto_compaction_retention_revisions > 0 => {
                let (eng, ret) = (engine.clone(), config.auto_compaction_retention_revisions);
                bg_handles.push(spawn_ticker(config.auto_compaction_check_interval(), true, shutdown_rx.clone(), move || {
                    let eng = eng.clone();
                    async move {
                        if !eng.is_leader() { return; }
                        let m = eng.state_machine().meta();
                        let target = m.current_revision - ret;
                        if target > m.compacted_revision && target > 0 {
                            debug!(target_revision = target, "Auto-compacting revision history (revision mode)");
                            let _ = eng.propose(Command::Compact(CompactionRequest { revision: target, physical: false })).await;
                        }
                    }
                }));
            }
            AutoCompactionMode::Periodic if config.auto_compaction_retention_secs > 0 => {
                let eng = engine.clone();
                let retention = Duration::from_secs(config.auto_compaction_retention_secs);
                let sample_interval = (retention / 10).clamp(Duration::from_millis(200), config.auto_compaction_check_interval());
                let history = Arc::new(Mutex::new(VecDeque::<(Instant, i64)>::with_capacity(64)));
                bg_handles.push(spawn_ticker(sample_interval, false, shutdown_rx.clone(), move || {
                    let (eng, history) = (eng.clone(), history.clone());
                    async move {
                        if !eng.is_leader() { return; }
                        let now = Instant::now();
                        let m = eng.state_machine().meta();
                        let target = {
                            let mut h = history.lock();
                            h.push_back((now, m.current_revision));
                            let mut expired_rev = None;
                            while let Some(&(ts, rev)) = h.front() {
                                if now.saturating_duration_since(ts) >= retention {
                                    expired_rev = Some(rev);
                                    h.pop_front();
                                } else {
                                    break;
                                }
                            }
                            expired_rev
                        };
                        if let Some(rev) = target && rev > m.compacted_revision && rev > 0 {
                            debug!(target_revision = rev, "Auto-compacting revision history (periodic mode)");
                            let _ = eng.propose(Command::Compact(CompactionRequest { revision: rev, physical: false })).await;
                        }
                    }
                }));
            }
            _ => {}
        }

        let metrics_addr = if let Some(maddr) = config.metrics_listen_addr {
            let ml = TcpListener::bind(maddr).await?;
            let bound_m = ml.local_addr()?;
            bg_handles.push(spawn_metrics_http_server(ml, engine.clone(), metrics.clone(), shutdown_rx.clone()));
            Some(bound_m)
        } else {
            None
        };

        let svc = EtcdServices {
            engine: engine.clone(), member_name: config.name.clone(), client_urls,
            watcher_channel_capacity: config.watcher_channel_capacity, shutdown_rx: shutdown_rx.clone(),
        };
        let (max_d, max_e) = (config.max_request_bytes, DEFAULT_MAX_RESPONSE_BYTES.max(config.max_request_bytes * 2));
        let (mut srv_rx, ka_i, ka_t) = (
            shutdown_rx.clone(),
            Duration::from_secs(config.http2_keepalive_interval_secs.max(1)),
            Duration::from_secs(config.http2_keepalive_timeout_secs.max(1)),
        );

        let mut builder = Server::builder()
            .tcp_nodelay(true)
            .http2_adaptive_window(Some(true))
            .max_concurrent_streams(Some(4096))
            .http2_keepalive_interval(Some(ka_i))
            .http2_keepalive_timeout(Some(ka_t));
        if let Some(tls) = client_tls {
            builder = builder.tls_config(tls).map_err(|e| RetcdError::InvalidArgument(format!("client server tls: {e}")))?;
        }

        let server_handle = tokio::spawn(async move {
            let res = builder
                .add_service(KvServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(WatchServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(LeaseServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(MaintenanceServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(ClusterServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(AuthServer::new(svc.clone()).max_decoding_message_size(max_d).max_encoding_message_size(max_e))
                .add_service(HealthServer::new(svc))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    while !*srv_rx.borrow() { if srv_rx.changed().await.is_err() { break; } }
                })
                .await;
            if let Err(err) = res { warn!(error = %err, "gRPC server exited"); }
        });

        info!(addr = %bound_addr, cluster_id = meta.cluster_id, member_id = meta.member_id, rev = meta.current_revision, "RETCD started");
        Ok(RunningServer { addr: bound_addr, peer_addr, metrics_addr, engine, metrics, shutdown_tx, server_handle, bg_handles })
    }
}

/// Hardened HTTP `/metrics` & `/healthz` server with bounded concurrency (64 slots) & 5s I/O timeout (anti-Slowloris).
fn spawn_metrics_http_server(
    listener: TcpListener,
    engine: Arc<dyn ConsensusEngine>,
    metrics: Arc<RetcdMetrics>,
    mut shutdown_rx: tokio_watch::Receiver<bool>,
) -> JoinHandle<()> {
    let conn_sem = Arc::new(Semaphore::new(METRICS_MAX_CONNS));
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                r = listener.accept() => r,
                _ = shutdown_rx.changed() => if *shutdown_rx.borrow() { break; } else { continue; },
            };
            let Ok((mut sock, _)) = accepted else { continue };
            let Ok(permit) = conn_sem.clone().try_acquire_owned() else {
                drop(sock);
                continue;
            };
            let (eng, met) = (engine.clone(), metrics.clone());
            tokio::spawn(async move {
                let _permit = permit;
                let mut req_buf = [0u8; 1024];
                let Ok(Ok(n)) = tokio::time::timeout(METRICS_IO_TIMEOUT, sock.read(&mut req_buf)).await else {
                    return;
                };
                if n == 0 { return; }
                let req_line = std::str::from_utf8(&req_buf[..n]).unwrap_or("");
                let (status, content_type, body) = if req_line.starts_with("GET /healthz") {
                    if eng.cluster_status().leader_id != 0 {
                        ("200 OK", "application/json", "{\"health\":\"true\"}\n".to_string())
                    } else {
                        ("503 Service Unavailable", "application/json", "{\"health\":\"false\"}\n".to_string())
                    }
                } else {
                    let s = met.snapshot();
                    let cs = eng.cluster_status();
                    let (db_bytes, _) = eng.state_machine().store().db_sizes();
                    let alarms_active = eng.state_machine().active_alarms(0, 0).len();
                    let mut body = format!(
                        "# TYPE retcd_mvcc_current_revision gauge\nretcd_mvcc_current_revision {}\n\
                         # TYPE retcd_mvcc_compacted_revision gauge\nretcd_mvcc_compacted_revision {}\n\
                         # TYPE retcd_mvcc_live_keys gauge\nretcd_mvcc_live_keys {}\n\
                         # TYPE retcd_lease_active gauge\nretcd_lease_active {}\n\
                         # TYPE retcd_watch_synced gauge\nretcd_watch_synced {}\n\
                         # TYPE retcd_watch_unsynced gauge\nretcd_watch_unsynced {}\n\
                         # TYPE retcd_watch_demotions_total counter\nretcd_watch_demotions_total {}\n\
                         # TYPE retcd_batches_committed_total counter\nretcd_batches_committed_total {}\n\
                         # TYPE retcd_commands_committed_total counter\nretcd_commands_committed_total {}\n\
                         # TYPE retcd_raft_term gauge\nretcd_raft_term {}\n\
                         # TYPE retcd_raft_applied_index gauge\nretcd_raft_applied_index {}\n\
                         # TYPE retcd_raft_is_leader gauge\nretcd_raft_is_leader {}\n\
                         # TYPE retcd_raft_is_learner gauge\nretcd_raft_is_learner {}\n\
                         # TYPE retcd_db_total_size_bytes gauge\nretcd_db_total_size_bytes {}\n\
                         # TYPE retcd_alarms_active gauge\nretcd_alarms_active {}\n",
                        s.current_revision, s.compacted_revision, s.live_keys, s.active_leases,
                        s.synced_watchers, s.unsynced_watchers, s.watcher_demotions,
                        s.batches_committed, s.commands_committed, cs.raft_term,
                        cs.raft_applied_index, u8::from(eng.is_leader()), u8::from(cs.is_learner),
                        db_bytes, alarms_active,
                    );
                    met.render_histograms(&mut body);
                    ("200 OK", "text/plain; version=0.0.4", body)
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tokio::time::timeout(METRICS_IO_TIMEOUT, sock.write_all(resp.as_bytes())).await;
            });
        }
    })
}
