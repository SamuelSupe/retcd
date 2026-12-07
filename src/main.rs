use std::path::PathBuf;

use clap::Parser;
use tracing::info;
use tracing_subscriber::EnvFilter;

use retcd::storage::RedbStore;
use retcd::{RetcdServer, ServerConfig};

#[derive(Debug, Parser)]
#[command(name = "retcd snapshot restore", about = "Restore a RETCD Maintenance::Snapshot file into a fresh data directory")]
struct SnapshotRestoreArgs {
    /// Path to the snapshot binary file captured via Maintenance::Snapshot
    snapshot_file: PathBuf,
    /// Target fresh data directory to restore into
    #[arg(long, default_value = "./retcd-data")]
    data_dir: PathBuf,
    #[arg(long)]
    cluster_id: Option<u64>,
    #[arg(long)]
    member_id: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.len() >= 3 && raw_args[1] == "snapshot" && raw_args[2] == "restore" {
        let mut restore_argv = vec!["retcd-snapshot-restore".to_string()];
        restore_argv.extend_from_slice(&raw_args[3..]);
        let args = SnapshotRestoreArgs::parse_from(restore_argv);
        let meta = RedbStore::restore_from_snapshot_file(
            &args.snapshot_file,
            &args.data_dir,
            args.cluster_id,
            args.member_id,
        )?;
        info!(
            data_dir = %args.data_dir.display(),
            cluster_id = meta.cluster_id,
            member_id = meta.member_id,
            revision = meta.current_revision,
            "Snapshot restored cleanly"
        );
        return Ok(());
    }

    let config = ServerConfig::parse();
    let running = RetcdServer::start(config).await?;
    info!(endpoint = %running.endpoint_url(), "Ready to accept ETCD v3 client connections");

    wait_for_shutdown_signal().await;
    info!("Shutdown signal received, flushing state and closing streams...");
    running.shutdown().await;
    info!("RETCD stopped cleanly");

    Ok(())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
