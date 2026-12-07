use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

use crate::consensus::raft_log::DEFAULT_WAL_CACHE_MAX_BYTES;
use crate::consensus::raft_types::RetcdNode;
use crate::error::{Result, RetcdError};

pub const DEFAULT_MAX_REQUEST_BYTES: usize = 1_572_864;
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_QUOTA_BACKEND_BYTES: i64 = 2 * 1024 * 1024 * 1024;
pub const MAX_LEASE_TTL_SECS: i64 = 9_000_000_000;
pub const DEFAULT_MAX_TXN_OPS: usize = 128;
pub const ETCD_COMPAT_VERSION: &str = "3.5.17";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum LinearizableReadMode {
    #[default]
    Lease,
    ReadIndex,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum AutoCompactionMode {
    #[default]
    Revision,
    Periodic,
}

#[derive(Debug, Clone, Parser)]
#[command(name = "retcd", version, about = "ETCD v3 protocol-compatible service registry in Rust")]
pub struct ServerConfig {
    #[arg(long, env = "RETCD_LISTEN_ADDR", default_value = "127.0.0.1:2379")]
    pub listen_addr: SocketAddr,
    #[arg(long, env = "RETCD_DATA_DIR", default_value = "./retcd-data")]
    pub data_dir: PathBuf,
    #[arg(long, env = "RETCD_NAME", default_value = "default")]
    pub name: String,
    #[arg(long, env = "RETCD_ADVERTISE_CLIENT_URLS", value_delimiter = ',')]
    pub advertise_client_urls: Vec<String>,
    #[arg(long, env = "RETCD_CLUSTER_ID")]
    pub cluster_id: Option<u64>,
    #[arg(long, env = "RETCD_MEMBER_ID")]
    pub member_id: Option<u64>,
    #[arg(long, default_value_t = DEFAULT_MAX_REQUEST_BYTES)]
    pub max_request_bytes: usize,
    #[arg(long, default_value_t = DEFAULT_MAX_TXN_OPS)]
    pub max_txn_ops: usize,
    #[arg(long, default_value_t = 256)]
    pub max_batch_size: usize,
    #[arg(long, default_value_t = 64 * 1024)]
    pub max_inline_value_bytes: usize,
    #[arg(long, default_value_t = 1024)]
    pub compaction_batch_size: usize,
    #[arg(long, env = "RETCD_QUOTA_BACKEND_BYTES", default_value_t = DEFAULT_QUOTA_BACKEND_BYTES)]
    pub quota_backend_bytes: i64,
    #[arg(long, default_value_t = 2000)]
    pub db_sync_interval_ms: u64,
    #[arg(long, default_value_t = DEFAULT_WAL_CACHE_MAX_BYTES)]
    pub raft_wal_cache_max_bytes: usize,
    #[arg(long, default_value_t = 300)]
    pub auth_token_ttl_secs: u64,
    #[arg(long, default_value_t = 10)]
    pub http2_keepalive_interval_secs: u64,
    #[arg(long, default_value_t = 20)]
    pub http2_keepalive_timeout_secs: u64,
    #[arg(long, default_value_t = 200)]
    pub lease_check_interval_ms: u64,
    #[arg(long, default_value_t = 128)]
    pub max_lease_revoke_per_tick: usize,
    #[arg(long, default_value_t = 30)]
    pub lease_checkpoint_interval_secs: u64,
    #[arg(long, default_value_t = 10)]
    pub min_restart_grace_ttl_secs: i64,
    #[arg(long, default_value_t = 512)]
    pub watcher_channel_capacity: usize,
    #[arg(long, default_value_t = 512 * 1024)]
    pub watch_fragment_max_bytes: usize,
    #[arg(long, default_value_t = 60)]
    pub progress_notify_interval_secs: u64,
    #[arg(long, value_enum, env = "RETCD_AUTO_COMPACTION_MODE", default_value_t = AutoCompactionMode::Revision)]
    pub auto_compaction_mode: AutoCompactionMode,
    #[arg(long, default_value_t = 10_000)]
    pub auto_compaction_retention_revisions: i64,
    #[arg(long, default_value_t = 0)]
    pub auto_compaction_retention_secs: u64,
    #[arg(long, default_value_t = 60)]
    pub auto_compaction_check_interval_secs: u64,
    #[arg(long, env = "RETCD_PEER_LISTEN_ADDR")]
    pub peer_listen_addr: Option<SocketAddr>,
    #[arg(long, env = "RETCD_ADVERTISE_PEER_URL")]
    pub advertise_peer_url: Option<String>,
    #[arg(long, env = "RETCD_INITIAL_CLUSTER", value_delimiter = ',')]
    pub initial_cluster: Vec<String>,
    #[arg(long, default_value_t = 150)]
    pub raft_heartbeat_interval_ms: u64,
    #[arg(long, default_value_t = 450)]
    pub raft_election_timeout_min_ms: u64,
    #[arg(long, default_value_t = 900)]
    pub raft_election_timeout_max_ms: u64,
    #[arg(long, default_value_t = 5000)]
    pub raft_snapshot_logs_since_last: u64,
    #[arg(long, default_value_t = 1000)]
    pub raft_max_in_snapshot_log_to_keep: u64,
    #[arg(long, value_enum, env = "RETCD_LINEARIZABLE_READ_MODE", default_value_t = LinearizableReadMode::Lease)]
    pub linearizable_read_mode: LinearizableReadMode,
    #[arg(long, env = "RETCD_METRICS_LISTEN_ADDR")]
    pub metrics_listen_addr: Option<SocketAddr>,
    #[arg(long, env = "RETCD_TLS_CERT_PATH")]
    pub tls_cert_path: Option<PathBuf>,
    #[arg(long, env = "RETCD_TLS_KEY_PATH")]
    pub tls_key_path: Option<PathBuf>,
    #[arg(long, env = "RETCD_TLS_CLIENT_CA_PATH")]
    pub tls_client_ca_path: Option<PathBuf>,
    #[arg(long, env = "RETCD_PEER_TLS_CERT_PATH")]
    pub peer_tls_cert_path: Option<PathBuf>,
    #[arg(long, env = "RETCD_PEER_TLS_KEY_PATH")]
    pub peer_tls_key_path: Option<PathBuf>,
    #[arg(long, env = "RETCD_PEER_TLS_CA_PATH")]
    pub peer_tls_ca_path: Option<PathBuf>,
}

impl Default for ServerConfig { fn default() -> Self { Self::parse_from(["retcd"]) } }

impl ServerConfig {
    pub fn effective_client_urls(&self, bound_addr: SocketAddr) -> Vec<String> {
        let scheme = if self.tls_cert_path.is_some() { "https" } else { "http" };
        if self.advertise_client_urls.is_empty() { vec![format!("{scheme}://{bound_addr}")] } else { self.advertise_client_urls.clone() }
    }
    pub fn lease_check_interval(&self) -> Duration { Duration::from_millis(self.lease_check_interval_ms.max(20)) }
    pub fn lease_checkpoint_interval(&self) -> Option<Duration> {
        (self.lease_checkpoint_interval_secs > 0).then(|| Duration::from_secs(self.lease_checkpoint_interval_secs))
    }
    pub fn db_sync_interval(&self) -> Option<Duration> {
        (self.db_sync_interval_ms > 0).then(|| Duration::from_millis(self.db_sync_interval_ms.max(50)))
    }
    pub fn progress_notify_interval(&self) -> Duration { Duration::from_secs(self.progress_notify_interval_secs.max(1)) }
    pub fn auto_compaction_check_interval(&self) -> Duration { Duration::from_secs(self.auto_compaction_check_interval_secs.max(1)) }

    pub fn client_server_tls(&self) -> Result<Option<ServerTlsConfig>> {
        build_server_tls(&self.tls_cert_path, &self.tls_key_path, &self.tls_client_ca_path)
    }
    pub fn peer_server_tls(&self) -> Result<Option<ServerTlsConfig>> {
        build_server_tls(&self.peer_tls_cert_path, &self.peer_tls_key_path, &self.peer_tls_ca_path)
    }
    pub fn peer_client_tls(&self) -> Result<Option<ClientTlsConfig>> {
        let Some(ca) = &self.peer_tls_ca_path else { return Ok(None) };
        let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(fs::read(ca)?));
        if let (Some(cert), Some(key)) = (&self.peer_tls_cert_path, &self.peer_tls_key_path) {
            tls = tls.identity(Identity::from_pem(fs::read(cert)?, fs::read(key)?));
        }
        Ok(Some(tls))
    }

    pub fn parse_initial_cluster(&self, local_id: u64, local_client_urls: &[String]) -> Result<BTreeMap<u64, RetcdNode>> {
        let mut members = BTreeMap::new();
        for raw in self.initial_cluster.iter().map(|s| s.trim()).filter(|s| !s.is_empty()) {
            let parts: Vec<&str> = raw.splitn(3, '=').collect();
            let (id_str, name, urls_part) = match parts.as_slice() {
                [id, url] => (*id, format!("node-{id}"), *url),
                [id, name, url] => (*id, (*name).to_string(), *url),
                _ => return Err(RetcdError::InvalidArgument(format!("invalid initial_cluster entry '{raw}'; expected '<id>=<peer_url>'"))),
            };
            let id: u64 = id_str.parse().map_err(|e| RetcdError::InvalidArgument(format!("invalid member id '{id_str}': {e}")))?;
            let (peer_url, parsed_client) = match urls_part.split_once('|') {
                Some((p, c)) => (p.to_string(), vec![c.to_string()]),
                None => (urls_part.to_string(), Vec::new()),
            };
            let (node_name, client_urls) = if id == local_id {
                (self.name.clone(), local_client_urls.to_vec())
            } else {
                (name, parsed_client)
            };
            members.insert(id, RetcdNode { name: node_name, peer_urls: vec![peer_url], client_urls });
        }
        Ok(members)
    }
}

fn build_server_tls(cert: &Option<PathBuf>, key: &Option<PathBuf>, ca: &Option<PathBuf>) -> Result<Option<ServerTlsConfig>> {
    match (cert, key) {
        (None, None) => Ok(None),
        (Some(c), Some(k)) => {
            let mut tls = ServerTlsConfig::new().identity(Identity::from_pem(fs::read(c)?, fs::read(k)?));
            if let Some(ca_path) = ca {
                tls = tls.client_ca_root(Certificate::from_pem(fs::read(ca_path)?));
            }
            Ok(Some(tls))
        }
        _ => Err(RetcdError::InvalidArgument("both TLS cert and key paths must be provided".into())),
    }
}
