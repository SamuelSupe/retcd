use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Prometheus histogram upper bounds in nanoseconds (50us .. 1s).
const BUCKET_BOUNDS_NS: [u64; 12] = [
    50_000,        // 50 us
    100_000,       // 100 us
    250_000,       // 250 us
    500_000,       // 500 us
    1_000_000,     // 1 ms
    2_500_000,     // 2.5 ms
    5_000_000,     // 5 ms
    10_000_000,    // 10 ms
    25_000_000,    // 25 ms
    50_000_000,    // 50 ms
    100_000_000,   // 100 ms
    1_000_000_000, // 1 s
];

const BUCKET_LABELS: [&str; 12] = [
    "0.00005", "0.0001", "0.00025", "0.0005", "0.001", "0.0025",
    "0.005", "0.01", "0.025", "0.05", "0.1", "1",
];

/// Lock-free, zero-allocation atomic latency histogram exported in Prometheus exposition format.
#[derive(Debug)]
pub struct LatencyHistogram {
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_ns: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
        }
    }
}

impl LatencyHistogram {
    #[inline]
    pub fn observe(&self, dur: Duration) {
        let ns = dur.as_nanos().min(u64::MAX as u128) as u64;
        self.count.fetch_add(1, Relaxed);
        self.sum_ns.fetch_add(ns, Relaxed);
        if let Some(idx) = BUCKET_BOUNDS_NS.iter().position(|&b| ns <= b) {
            self.buckets[idx].fetch_add(1, Relaxed);
        }
    }

    pub fn count(&self) -> u64 { self.count.load(Relaxed) }

    pub fn render_prometheus(&self, out: &mut String, name: &str) {
        let _ = writeln!(out, "# TYPE {name} histogram");
        let mut cumulative = 0u64;
        for (i, label) in BUCKET_LABELS.iter().enumerate() {
            cumulative += self.buckets[i].load(Relaxed);
            let _ = writeln!(out, "{name}_bucket{{le=\"{label}\"}} {cumulative}");
        }
        let total = self.count.load(Relaxed);
        let sum_secs = self.sum_ns.load(Relaxed) as f64 / 1e9;
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {total}");
        let _ = writeln!(out, "{name}_sum {sum_secs:.9}");
        let _ = writeln!(out, "{name}_count {total}");
    }
}

#[derive(Debug, Default)]
pub struct RetcdMetrics {
    pub current_revision: AtomicI64,
    pub compacted_revision: AtomicI64,
    pub live_keys: AtomicU64,
    pub active_leases: AtomicU64,
    pub synced_watchers: AtomicU64,
    pub unsynced_watchers: AtomicU64,
    pub batches_committed: AtomicU64,
    pub commands_committed: AtomicU64,
    pub watcher_demotions: AtomicU64,
    pub wal_fsync_duration: LatencyHistogram,
    pub apply_batch_duration: LatencyHistogram,
    pub grpc_range_duration: LatencyHistogram,
    pub grpc_put_duration: LatencyHistogram,
    pub grpc_txn_duration: LatencyHistogram,
}

#[derive(Debug, Clone, Copy)]
pub struct MetricsSnapshot {
    pub current_revision: i64,
    pub compacted_revision: i64,
    pub live_keys: u64,
    pub active_leases: u64,
    pub synced_watchers: u64,
    pub unsynced_watchers: u64,
    pub batches_committed: u64,
    pub commands_committed: u64,
    pub watcher_demotions: u64,
    pub wal_fsync_count: u64,
    pub apply_batch_count: u64,
    pub grpc_range_count: u64,
    pub grpc_put_count: u64,
    pub grpc_txn_count: u64,
}

impl RetcdMetrics {
    pub fn new() -> Self { Self::default() }
    pub fn set_revisions(&self, cur: i64, comp: i64) { self.current_revision.store(cur, Relaxed); self.compacted_revision.store(comp, Relaxed); }
    pub fn set_live_keys(&self, n: usize) { self.live_keys.store(n as u64, Relaxed); }
    pub fn set_active_leases(&self, n: usize) { self.active_leases.store(n as u64, Relaxed); }
    pub fn set_watchers(&self, synced: usize, unsynced: usize) { self.synced_watchers.store(synced as u64, Relaxed); self.unsynced_watchers.store(unsynced as u64, Relaxed); }
    pub fn record_batch(&self, cmds: usize) { self.batches_committed.fetch_add(1, Relaxed); self.commands_committed.fetch_add(cmds as u64, Relaxed); }
    pub fn record_watcher_demotion(&self) { self.watcher_demotions.fetch_add(1, Relaxed); }
    pub fn observe_wal_fsync(&self, d: Duration) { self.wal_fsync_duration.observe(d); }
    pub fn observe_apply_batch(&self, d: Duration) { self.apply_batch_duration.observe(d); }
    pub fn observe_grpc_range(&self, d: Duration) { self.grpc_range_duration.observe(d); }
    pub fn observe_grpc_put(&self, d: Duration) { self.grpc_put_duration.observe(d); }
    pub fn observe_grpc_txn(&self, d: Duration) { self.grpc_txn_duration.observe(d); }

    pub fn render_histograms(&self, out: &mut String) {
        self.wal_fsync_duration.render_prometheus(out, "retcd_raft_wal_fsync_duration_seconds");
        self.apply_batch_duration.render_prometheus(out, "retcd_apply_batch_duration_seconds");
        self.grpc_range_duration.render_prometheus(out, "retcd_grpc_range_duration_seconds");
        self.grpc_put_duration.render_prometheus(out, "retcd_grpc_put_duration_seconds");
        self.grpc_txn_duration.render_prometheus(out, "retcd_grpc_txn_duration_seconds");
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            current_revision: self.current_revision.load(Relaxed),
            compacted_revision: self.compacted_revision.load(Relaxed),
            live_keys: self.live_keys.load(Relaxed),
            active_leases: self.active_leases.load(Relaxed),
            synced_watchers: self.synced_watchers.load(Relaxed),
            unsynced_watchers: self.unsynced_watchers.load(Relaxed),
            batches_committed: self.batches_committed.load(Relaxed),
            commands_committed: self.commands_committed.load(Relaxed),
            watcher_demotions: self.watcher_demotions.load(Relaxed),
            wal_fsync_count: self.wal_fsync_duration.count(),
            apply_batch_count: self.apply_batch_duration.count(),
            grpc_range_count: self.grpc_range_duration.count(),
            grpc_put_count: self.grpc_put_duration.count(),
            grpc_txn_count: self.grpc_txn_duration.count(),
        }
    }
}
