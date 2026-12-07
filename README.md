<div align="center">
  <img src="docs/banner.svg" alt="RETCD Banner" width="100%" />

  <p>
    <a href="https://github.com/SamuelSupe/retcd/actions/workflows/ci.yml"><img src="https://github.com/SamuelSupe/retcd/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <img src="https://img.shields.io/badge/Rust-2024%20Edition-orange?logo=rust" alt="Rust 2024" />
    <img src="https://img.shields.io/badge/ETCD%20Compat-v3.5.17-38bdf8" alt="ETCD v3.5.17 Compat" />
    <img src="https://img.shields.io/badge/Raft-OpenRaft%200.10-4ade80" alt="OpenRaft 0.10" />
    <img src="https://img.shields.io/badge/Storage-WAL%20%2B%20redb%205.0-a78bfa" alt="WAL + redb 5.0" />
    <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/License-MIT%20%2F%20Apache--2.0-blue" alt="License" /></a>
  </p>

  <p>
    <strong>English</strong> &nbsp;|&nbsp; <a href="README_zh.md">简体中文</a>
  </p>

  <p>
    <strong>RETCD</strong> is a high-performance, ~8,000-LOC pure Rust implementation of an <strong>ETCD v3.5 wire-compatible</strong> distributed key-value store &amp; service registry — verified against both official Rust <code>etcd-client</code> and Go <code>go.etcd.io/etcd/client/v3</code> (including <code>concurrency.Mutex</code> and <code>concurrency.Election</code>).
  </p>
</div>

---

## Highlights

- **Drop-in ETCD v3.5.17 gRPC Wire Compatibility**: Full `KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`, `Auth` (RBAC), and `grpc.health.v1.Health` services over HTTP/2 + optional client/peer **mTLS** (`tonic` + `rustls`/`ring`).
- **Single-`fsync` Segmented WAL + `redb` Dual-Engine Storage**: Both multi-node Raft (`SegmentedRaftWal`) and standalone (`StandaloneWal`) persist mutations via append-only CRC32-framed 16 MiB segments with single `sync_data()`, directory `fsync`, OOM-safe torn-tail recovery, and bounded-RAM cold segment spill — while `retcd.redb` handles MVCC materialization with `Durability::None` + periodic background checkpoints.
- **High-Throughput Multi-Node Raft (`openraft 0.10`)**:
  - Native gRPC bidirectional streaming log replication (`StreamAppend`).
  - Zero-delay adaptive pipelined `Command::Batch` coalescing (`PROPOSE_PIPELINE_DEPTH = 4`).
  - **Linearizable Follower Local Reads**: ping-pong coalesced 17-byte `ReadIndex` barrier + local `LiveIndex` execution (**50,649 ops/s** across 200 concurrent readers on a Follower).
  - Atomic point-in-time Raft snapshots (single `ReadTransaction` for Raft metadata + MVCC state) streamed in 64 KiB chunks.
- **Sub-Microsecond In-Memory Indexing & Zero-Copy Hot Paths**:
  - `LiveIndex`: DoS-safe `foldhash` (`O(1)` exact lookup at **33 ns**) paired with an **Order-Statistic B-Tree (`OsNode`)** for strict `O(log N)` writes, deletes, and range counts (**90 ns** over 10k keys; **210 ns** over 100k keys).
  - `KeyHistory::Single` zero-heap-allocation inline history + zero-disk-I/O historical `count_at` (**146x** speedup) + `prev_rev` 16-byte disk pointers (50% write I/O reduction).
  - `LeaseManager` decoupled lock: high-frequency `LeaseKeepAlive` heartbeats never block `Range` reads.
- **Scalable Async Watch Engine**: Exact `HashMap` + path-compressed `PrefixRadixNode` trie + FIFO off-apply-thread dispatch + `spawn_blocking` coalesced catch-up scans + `O(1)` stream/progress secondary indices.
- **Production Operations Built In**: Storage quota & `NOSPACE` alarms, `revision` & `periodic` auto-compaction, cluster-wide stateless HMAC-SHA256 RBAC auth (`PBKDF2-HMAC-SHA256`), zero-temp-file streaming `Maintenance::Snapshot`, `retcd snapshot restore` CLI, and hardened Prometheus `/metrics` with lock-free latency histograms + `/healthz`.

---

## Architecture

```mermaid
flowchart TB
    Client["ETCD v3 Clients (Go clientv3 / Rust etcd-client / etcdctl)"]
    Prom["Prometheus / K8s Probes (/metrics, /healthz)"]

    subgraph Access["1. Access & Security Layer (src/server/, src/auth/)"]
        GRPC["gRPC Server (tonic + HTTP/2 + optional mTLS)<br/>KV · Watch · Lease · Cluster · Maintenance · Auth · Health"]
        RBAC["AuthManager (AtomicBool zero-cost bypass;<br/>PBKDF2-HMAC-SHA256 + Stateless Cluster HMAC Tokens)"]
        HTTP["Hardened HTTP Server (64-conn Semaphore + 5s Timeout)<br/>Metrics Gauges + 5 Lock-Free Latency Histograms"]
    end

    subgraph Consensus["2. Consensus & Replication Layer (src/consensus/)"]
        Engine["ConsensusEngine Trait (OpenRaftEngine / StandaloneEngine)"]
        Coalesce["Adaptive Pipelined Command::Batch Coalescer<br/>& Ping-Pong ReadIndex Barrier Coalescer"]
        Peer["PeerRaft gRPC (mTLS)<br/>Bidi StreamAppend · Zero-Clone Forward · 64 KiB Snapshots"]
        WAL["SegmentedRaftWal / StandaloneWal<br/>CRC32 16 MiB Segments · Single sync_data · Bounded RAM Cache"]
    end

    subgraph SM["3. Deterministic State Machine & MVCC (src/mvcc/, src/lease/)"]
        Overlay["BatchOverlay (Read-Lock Staging -> Disk Commit -> µs Swap)"]
        Live["LiveIndex: foldhash O(1) Exact + OsNode O(log N) Counted B-Tree"]
        Hist["KeyHistory::Single / Multi + Hybrid Cold-Value Hydration"]
        Lease["LeaseManager (Decoupled RwLock · O(log N) Expiry · Dirty Checkpoints)"]
    end

    subgraph Async["4. Async Event Hub (src/watch/)"]
        Watch["WatchHub: Exact Map + Path-Compressed PrefixRadixNode<br/>FIFO Async Fan-Out · Coalesced spawn_blocking Catch-Up"]
    end

    subgraph Store["5. Persistent Store (src/storage/)"]
        Redb["RedbStore (retcd.redb · Durability::None + Periodic Sync)<br/>16B prev_rev Pointers · Atomic Point-in-Time Streaming Snapshots"]
    end

    Client --> GRPC --> RBAC --> Engine
    Prom --> HTTP
    Engine --> Coalesce
    Coalesce --> Peer
    Coalesce --> WAL
    WAL --> Overlay
    Overlay --> Redb
    Overlay --> Live
    Overlay --> Hist
    Overlay --> Lease
    Overlay --> Watch
    Watch -. "Catch-Up Scans" .-> Redb
    Hist -. "Cold Hydration & Hist Range" .-> Redb
```

---

## Performance Benchmarks

Measured in `--release` mode on Apple Silicon (macOS APFS NVMe) via `tests/bench_perf.rs`:

| Benchmark | Measured Latency / Time | Throughput | Notes |
| :--- | ---: | ---: | :--- |
| `[4]` Exact single-key `Range` (10k live keys) | **0.033 µs/op** | **30,612,251 ops/s** | Zero-clone borrowed `foldhash` lookup |
| `[2]` Prefix `Range count_only` (10k live keys) | **0.09 µs/op** | **11,368,998 ops/s** | `OsNode` B-Tree (`3,224x` vs initial `290 µs`) |
| `[15]` Range `count_only` (**100,000** random keys) | **0.21 µs/op** | **4,858,296 ops/s** | Strict `O(log N)` rank difference |
| `[3]` Prefix `Range limit=10` (10k live keys) | **0.31 µs/op** | **3,213,497 ops/s** | Early-stop B-Tree leaf scan |
| `[5]` `WatchHub` exact-key fan-out | **0.130 µs/op** | **7,691,814 ops/s** | Single-event zero-alloc `deliver_single` |
| `[5b]` `WatchHub` 2,000-prefix fan-out | **0.180 µs/op** | **5,546,312 ops/s** | Path-compressed `PrefixRadixNode` trie |
| `[10]` Historical `Range(rev=9500, count_only)` (10k keys) | **23.14 µs/op** | **43,212 ops/s** | Zero-disk-I/O (`146x` faster than redb scan) |
| `[9]` Historical `Range(rev=9500, limit=10)` (10k keys) | **38.79 µs/op** | **25,783 ops/s** | Limited fetch (`84x` faster than full scan) |
| `[14]` 100,000 random-key `OsBTree` load (1 txn) | **240.42 ms** | **415,930 ops/s** | Full MVCC + `redb` materialization |
| `[7]` **3-Node Raft** Follower single-stream linearizable `Range` | **188.4 µs/op** | **5,307 ops/s** | Local Follower read via 17B `ReadIndex` |
| `[13]` **3-Node Raft** Follower 200-conc linearizable `Range` | **3.95 ms** | **50,649 ops/s** | Coalesced barrier + local Follower execution |
| `[12]` **3-Node Raft** Follower 200-conc replicated `Put` | **21.86 ms** | **9,147 ops/s** | `Command::Batch` + bidi `StreamAppend` + WAL |
| `[16]` **Standalone** Segmented WAL 200-conc `Put` | **9.85 ms** | **20,308 ops/s** | Group-committed CRC32 WAL (`sync_data`) |

Reproduce locally:
```bash
cargo test --release --test bench_perf -- --ignored --nocapture
```

---

## Feature Matrix

| Category | Capabilities |
| :--- | :--- |
| **KV & MVCC** | `Range` (exact, prefix, `[start, end)`, `[0x00]` all-keys, historical `revision`, `serializable`, `sort_order`/`sort_target`, `limit`/`more`, `count_only`, `keys_only`, min/max mod & create rev filters), `Put` (`lease`, `prev_kv`, `ignore_value`, `ignore_lease`), `DeleteRange` (`prev_kv`), `Txn` (all `Compare` targets + range compare + nested `Txn` + duplicate-key checks), `Compact` (`physical` + background incremental chunk compaction) |
| **Watch** | Multiplexed bidirectional streaming (`watch_id`), `Create`/`Cancel`/`Progress`, historical `start_revision` catch-up with coalesced `spawn_blocking` scans, `prev_kv`, `NOPUT`/`NODELETE` filters, `progress_notify`, `fragment`, compaction cancellation, automatic slow-consumer demotion & promotion |
| **Lease** | `LeaseGrant`, `LeaseRevoke` (atomic cascade delete + `DELETE` watch events), `LeaseKeepAlive` bidirectional stream (lock-decoupled from KV reads), `LeaseTimeToLive` (`keys`), `LeaseLeases`, `LeaseRevokeBatch` storm throttling, dirty-only remaining-TTL checkpoints, restart grace TTL |
| **Raft Cluster** | OpenRaft 0.10 consensus, Pre-Vote, native bidi-streaming `StreamAppend`, symmetric 2/3 cold bootstrap, transparent Follower→Leader forwarding, Follower local linearizable reads (`lease` or `read-index`), `MemberAdd`/`MemberRemove`/`MemberUpdate`/`MemberPromote`/`MemberList`, `MoveLeader`, atomic point-in-time streaming snapshots |
| **Security** | Client TLS / mTLS (`--tls-cert-path`, `--tls-key-path`, `--tls-client-ca-path`), Peer mTLS (`--peer-tls-*`), Raft-replicated RBAC (`AuthEnable`/`Disable`/`Status`/`Authenticate`, full `User*` & `Role*` APIs, PBKDF2-HMAC-SHA256 + cluster-wide HMAC-SHA256 tokens) |
| **Operations** | Storage quota & `NOSPACE` alarms (`Maintenance::Alarm`), `revision` & `periodic` auto-compaction, zero-temp-file streaming `Maintenance::Snapshot`, `retcd snapshot restore` CLI, `Defragment`, `Hash` / `HashKV`, `grpc.health.v1.Health`, hardened HTTP `/healthz` & Prometheus `/metrics` with latency histograms |

---

## Quick Start

### Build

`retcd` bundles `protoc-bin-vendored` in `build.rs`, so compiling the server binary requires **no system `protoc` installation**:

```bash
cargo build --release --bin retcd
```

### 1. Standalone Mode

```bash
./target/release/retcd \
  --listen-addr 127.0.0.1:2379 \
  --metrics-listen-addr 127.0.0.1:2381 \
  --data-dir ./retcd-data
```

### 2. 3-Node Raft Cluster

Enable `OpenRaftEngine` by setting `--peer-listen-addr` and `--initial-cluster`:

```bash
CLUSTER="1=http://127.0.0.1:2380,2=http://127.0.0.1:2480,3=http://127.0.0.1:2580"

# Node 1
./target/release/retcd --name node-1 --cluster-id 42 --member-id 1 \
  --listen-addr 127.0.0.1:2379 --peer-listen-addr 127.0.0.1:2380 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node1 &

# Node 2
./target/release/retcd --name node-2 --cluster-id 42 --member-id 2 \
  --listen-addr 127.0.0.1:2479 --peer-listen-addr 127.0.0.1:2480 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node2 &

# Node 3
./target/release/retcd --name node-3 --cluster-id 42 --member-id 3 \
  --listen-addr 127.0.0.1:2579 --peer-listen-addr 127.0.0.1:2580 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node3 &
```

To dynamically add a 4th node, call `Cluster::MemberAdd` (`is_learner=true` or `false`) to obtain its assigned `member_id`, then start Node 4 with `--member-id <ID> --peer-listen-addr <ADDR>` and **without** `--initial-cluster`.

### 3. Snapshot Restore CLI

Restore any snapshot captured via `Maintenance::Snapshot` into a fresh data directory:

```bash
./target/release/retcd snapshot restore backup.snap \
  --data-dir ./restored-data \
  --cluster-id 42 \
  --member-id 1
```

### 4. Prometheus Metrics & Health Probes

When `--metrics-listen-addr` is enabled:
- `GET /healthz` → `200 OK` (`{"health":"true"}`) when a Leader is active, `503 Service Unavailable` otherwise.
- `GET /metrics` → Prometheus exposition format including MVCC revisions, live keys, leases, watchers, Raft term/applied index, active alarms, DB size, and 5 latency histograms (`retcd_raft_wal_fsync_duration_seconds`, `retcd_apply_batch_duration_seconds`, `retcd_grpc_range_duration_seconds`, `retcd_grpc_put_duration_seconds`, `retcd_grpc_txn_duration_seconds`).
- Standard gRPC `grpc.health.v1.Health` (`Check` / `Watch`) is always served on `--listen-addr`.

---

## Configuration Reference

All CLI flags are also configurable via `RETCD_*` environment variables (run `retcd --help` for the full list):

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--listen-addr` | `127.0.0.1:2379` | Client gRPC listen address |
| `--data-dir` | `./retcd-data` | Persistent data directory (`retcd.redb` + `wal/`) |
| `--name` | `default` | Member name reported in `MemberList` |
| `--peer-listen-addr` | _(none)_ | Internal Raft peer gRPC address (enables multi-node Raft) |
| `--initial-cluster` | _(empty)_ | Comma-separated `<id>=<peer_url>` bootstrap members |
| `--linearizable-read-mode` | `lease` | Linearizable read mode: `lease` (fastest) or `read-index` (quorum heartbeat) |
| `--metrics-listen-addr` | _(none)_ | Optional HTTP `/metrics` & `/healthz` listen address |
| `--quota-backend-bytes` | `2147483648` (2 GiB) | Storage quota triggering `NOSPACE` alarm (`0` disables) |
| `--db-sync-interval-ms` | `2000` | Periodic dirty `retcd.redb` durable sync interval (`0` disables) |
| `--raft-wal-cache-max-bytes` | `67108864` (64 MiB) | In-memory Raft WAL cache budget before cold disk spill |
| `--max-inline-value-bytes` | `65536` (64 KiB) | Max value size kept resident in `LiveIndex` (larger values hydrate from `redb`) |
| `--max-batch-size` | `256` | Max commands coalesced per `Command::Batch` / Group Commit |
| `--auto-compaction-mode` | `revision` | Auto-compaction mode: `revision` or `periodic` |
| `--auto-compaction-retention-revisions` | `10000` | Revision retention window in `revision` mode (`0` disables) |
| `--auto-compaction-retention-secs` | `0` | Time retention window in seconds for `periodic` mode |
| `--compaction-batch-size` | `1024` | Keys compacted per incremental background slice |
| `--auth-token-ttl-secs` | `300` | Signed HMAC bearer token TTL when Auth is enabled |
| `--tls-cert-path` / `--tls-key-path` / `--tls-client-ca-path` | _(none)_ | Client gRPC TLS / mTLS PEM paths |
| `--peer-tls-cert-path` / `--peer-tls-key-path` / `--peer-tls-ca-path` | _(none)_ | Inter-node Raft peer mTLS PEM paths |

---

## Testing & Verification

### Rust Test Suite (31 Tests)

> Note: The `etcd-client` dev-dependency invokes `protoc` in its build script. Install `protobuf` (`brew install protobuf` on macOS or `apt-get install protobuf-compiler` on Debian/Ubuntu) when running integration tests.

```bash
cargo clippy --all-targets -- -D warnings
cargo test
```

Test suites included:
- `tests/etcd_client_compat.rs` (7 tests): KV CRUD, Txn CAS/locks, MVCC compaction, Watch history/filters/progress, Lease keepalive & expiry, Group Commit concurrency, Maintenance & Cluster APIs.
- `tests/raft_cluster.rs` (4 tests): 3-node replication & leader failover, `MoveLeader` + dynamic 4th node streaming snapshot, client & peer mTLS, asymmetric 2/3 bootstrap + `ReadIndex` mode.
- `tests/property_invariants.rs` (12 tests): Randomized `proptest` MVCC/Txn/Watch/Compaction/Replica-convergence invariants & WAL torn-tail recovery.
- `tests/p0_p1_p2_verification.rs` (7 tests): 0-byte WAL magic repair + 4 GiB length OOM guard + cold WAL spill, concurrent `apply()` atomic snapshot consistency, coalesced Watch catch-up, 2,000-step `OsBTree` randomized oracle, simulated power-loss `StandaloneWal` recovery, Slowloris `/metrics` histograms + periodic compaction + zero-temp streaming snapshot + CLI restore + quota `NOSPACE` lifecycle, and 3-node distributed RBAC.
- `tests/persistence_recovery.rs` (1 test): Full restart recovery of KV history, compaction, and leases.

### Official Go `go.etcd.io/etcd/client/v3` v3.5.17 Suite

Runs `clientv3` CRUD, Watch, Lease KeepAlive, `rpctypes.ErrCompacted`, and `concurrency.NewMutex` + `concurrency.NewElection` directly against a live 3-node `retcd` Follower:

```bash
cd tests/go_compat
RETCD_ENDPOINT=127.0.0.1:2479 go test -count=1 -v ./...
```

---

## Scope & Design Trade-Offs

- **Memory-Resident Index**: Like upstream ETCD's `treeIndex`, `KeyIndex` holds live key metadata and uncompacted revision pointers in RAM (`--max-inline-value-bytes` bounds inline value RAM, and `--raft-wal-cache-max-bytes` bounds WAL RAM). Ideal for service registries and control-plane workloads up to millions of keys.
- **Read Consistency Mode**: `--linearizable-read-mode=lease` delivers the lowest latency on stable LANs; for cross-AZ or clock-skew-sensitive environments, switch to `--linearizable-read-mode=read-index`.
- **Protocol & Format Scope**: gRPC v3 only (no HTTP/JSON gRPC-Gateway proxy), and snapshots use RETCD's compact streaming binary format (restorable via `retcd snapshot restore`) rather than Go `bbolt` files.

---

## License

Dual-licensed under either of:
- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option.
