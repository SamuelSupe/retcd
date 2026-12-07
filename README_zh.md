<div align="center">
  <img src="docs/banner.svg" alt="RETCD Banner" width="100%" />

  <p>
    <a href="https://github.com/SamuelSupe/retcd/actions/workflows/ci.yml"><img src="https://github.com/SamuelSupe/retcd/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <img src="https://img.shields.io/badge/Rust-2024%20Edition-orange?logo=rust" alt="Rust 2024" />
    <img src="https://img.shields.io/badge/ETCD%20Compat-v3.5.17-38bdf8" alt="ETCD v3.5.17 兼容" />
    <img src="https://img.shields.io/badge/Raft-OpenRaft%200.10-4ade80" alt="OpenRaft 0.10" />
    <img src="https://img.shields.io/badge/Storage-WAL%20%2B%20redb%205.0-a78bfa" alt="WAL + redb 5.0" />
    <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/License-MIT%20%2F%20Apache--2.0-blue" alt="开源协议" /></a>
  </p>

  <p>
    <a href="README.md">English</a> &nbsp;|&nbsp; <strong>简体中文</strong>
  </p>

  <p>
    <strong>RETCD</strong> 是一个用纯 Rust 编写（约 8,000 行核心代码）、协议级兼容 <strong>ETCD v3.5</strong> 的高性能持久化分布式服务注册中心与 KV 存储，已通过官方 Rust <code>etcd-client</code> 与官方 Go <code>go.etcd.io/etcd/client/v3</code>（含 <code>concurrency.Mutex</code> 分布式锁与 <code>concurrency.Election</code> 选主）真实 3 节点集群回归验证。
  </p>
</div>

---

## 核心亮点

- **开箱即用的 ETCD v3.5.17 gRPC 协议兼容**：完整实现 `KV`、`Watch`、`Lease`、`Cluster`、`Maintenance`、`Auth`（RBAC）与 `grpc.health.v1.Health` 7 套 gRPC 服务，支持客户端与节点间 **mTLS**（`tonic` + `rustls`/`ring`）。
- **单 `fsync` 分段二进制 WAL + `redb` 双引擎架构**：Raft 集群（`SegmentedRaftWal`）与单机模式（`StandaloneWal`）均使用 16 MiB 分段 CRC32 追加日志完成单次 `sync_data()` 落盘（含目录 `fsync`、防 4 GiB 损坏长度 OOM 的崩溃尾帧修复、以及 64 MiB 内存预算冷段回读）；状态机 `retcd.redb` 采用 `Durability::None` + 周期性后台脏刷盘。
- **高吞吐多节点 Raft 集群（`openraft 0.10`）**：
  - 原生 gRPC 双向持久流日志复制（`StreamAppend`）。
  - 零延迟自适应流水线 `Command::Batch` 提案合批（`PROPOSE_PIPELINE_DEPTH = 4`）。
  - **Follower 本地线性一致读**：通过乒乓合批的 17 字节 `ReadIndex` 屏障在 Follower 本地直接读取 `LiveIndex`，3 节点 Follower 200 并发线性读实测达 **50,649 ops/s**。
  - 同一 `redb::ReadTransaction` 内原子导出的时间点快照（64 KiB 分块流式安装）。
- **亚微秒级内存索引与零拷贝热路径**：
  - `LiveIndex`：DoS 安全的 `foldhash`（`O(1)` 精确查询仅 **33 ns**）+ **Order-Statistic B-Tree（`OsNode`）**，10k 键 `count_only` 仅 **90 ns**，100k 随机键 `count_only` 仅 **210 ns**，写/删/区间计数全部严格 `O(log N)`。
  - 单版本键零堆分配内联 `KeyHistory::Single` + 零磁盘 I/O 历史 `count_at`（**146x** 提速）+ 16 字节 `prev_rev` 指针（磁盘写放大减半）。
  - `LeaseManager` 独立拆锁：高频 `LeaseKeepAlive` 心跳完全不阻塞 `Range` 并发读。
- **高扩展异步 Watch 引擎**：精确表 + 路径压缩基数树 `PrefixRadixNode` + FIFO 异步离主线程扇出 + `spawn_blocking` 重叠区间合并追赶 + `by_stream`/`progress_watchers` 二级索引。
- **生产运维特性齐备**：存储配额与 `NOSPACE` Alarm、`revision` 与 `periodic` 两种自动压缩、集群级无状态 HMAC-SHA256 RBAC 鉴权（`PBKDF2-HMAC-SHA256`）、零临时文件流式快照、`retcd snapshot restore` 恢复子命令、防 Slowloris 加固的 Prometheus `/metrics`（含 5 组无锁延迟直方图）与 `/healthz`。

---

## 整体架构

```mermaid
flowchart TB
    Client["ETCD v3 客户端 (Go clientv3 / Rust etcd-client / etcdctl)"]
    Prom["Prometheus / K8s 探针 (/metrics, /healthz)"]

    subgraph Access["1. 协议接入与安全层 (src/server/, src/auth/)"]
        GRPC["gRPC 服务端 (tonic + HTTP/2 + 可选 mTLS)<br/>KV · Watch · Lease · Cluster · Maintenance · Auth · Health"]
        RBAC["AuthManager (未启用 AtomicBool 零开销旁路;<br/>PBKDF2-HMAC-SHA256 + 跨节点无状态 HMAC Token)"]
        HTTP["加固 HTTP 端 (64 并发信号量 + 5s 读写超时)<br/>核心指标 Gauge + 5 组无锁延迟直方图"]
    end

    subgraph Consensus["2. 共识与复制层 (src/consensus/)"]
        Engine["ConsensusEngine 抽象 (OpenRaftEngine / StandaloneEngine)"]
        Coalesce["自适应流水线 Command::Batch 聚批<br/>& 乒乓 ReadIndex 读屏障合批"]
        Peer["PeerRaft 内部 gRPC (mTLS)<br/>双向流 StreamAppend · 零克隆转发 · 64 KiB 流式快照"]
        WAL["SegmentedRaftWal / StandaloneWal<br/>CRC32 16 MiB 分段日志 · 单次 sync_data · 内存预算冷段回读"]
    end

    subgraph SM["3. 确定性状态机与 MVCC 索引层 (src/mvcc/, src/lease/)"]
        Overlay["BatchOverlay (读锁预演 -> 落盘 -> 微秒切内存)"]
        Live["LiveIndex: foldhash O(1) 精确表 + OsNode O(log N) 计数 B-Tree"]
        Hist["KeyHistory::Single / Multi + 冷大 Value 按需水合"]
        Lease["LeaseManager (独立 RwLock · O(log N) 过期队列 · 仅脏租约检查点)"]
    end

    subgraph Async["4. 异步事件层 (src/watch/)"]
        Watch["WatchHub: 精确表 + 路径压缩 PrefixRadixNode 基数树<br/>FIFO 异步扇出 · 合并区间 spawn_blocking 追赶"]
    end

    subgraph Store["5. 持久化存储层 (src/storage/)"]
        Redb["RedbStore (retcd.redb · Durability::None + 定期脏刷盘)<br/>16B prev_rev 指针 · 同事务原子快照 · 零临时文件流式导出"]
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
    Watch -. "慢 Watcher 追赶扫盘" .-> Redb
    Hist -. "冷值水合 / 历史版本回查" .-> Redb
```

---

## 性能基准（`--release` 实测）

测试环境：Apple Silicon（macOS APFS NVMe），直接运行 `tests/bench_perf.rs` 测得：

| 基准项 | 实测延迟 / 耗时 | 吞吐量 | 技术说明 |
| :--- | ---: | ---: | :--- |
| `[4]` 单 Key 精确 `Range`（10k 活跃键） | **0.033 µs/op** | **30,612,251 ops/s** | 零拷贝借用 `foldhash` 查询 |
| `[2]` 前缀 `Range count_only`（10k 活跃键） | **0.09 µs/op** | **11,368,998 ops/s** | `OsNode` 计数 B-Tree（较初始 `290 µs` 加速 `3,224x`） |
| `[15]` 区间 `Range count_only`（**10 万**随机键） | **0.21 µs/op** | **4,858,296 ops/s** | 严格 `O(log N)` 秩差计算 |
| `[3]` 前缀 `Range limit=10`（10k 活跃键） | **0.31 µs/op** | **3,213,497 ops/s** | B-Tree 叶子早停扫描 |
| `[5]` `WatchHub` 精确 Key 扇出 | **0.130 µs/op** | **7,691,814 ops/s** | 单事件零分配 `deliver_single` |
| `[5b]` `WatchHub` 2,000 独立前缀扇出 | **0.180 µs/op** | **5,546,312 ops/s** | 路径压缩 `PrefixRadixNode` 基数树 |
| `[10]` 历史 `Range(rev=9500, count_only)`（10k 键） | **23.14 µs/op** | **43,212 ops/s** | 零磁盘 I/O（较回盘扫描提速 `146x`） |
| `[9]` 历史 `Range(rev=9500, limit=10)`（10k 键） | **38.79 µs/op** | **25,783 ops/s** | 仅回查前 10 条记录（提速 `84x`） |
| `[14]` 100,000 随机键 `OsBTree` 批量写入（单事务） | **240.42 ms** | **415,930 ops/s** | 完整 MVCC + `redb` 持久化 |
| `[7]` **3 节点集群** Follower 单流线性读 `Range` | **188.4 µs/op** | **5,307 ops/s** | 17B `ReadIndex` + Follower 本地执行 |
| `[13]` **3 节点集群** Follower 200 并发线性读 `Range` | **3.95 ms** | **50,649 ops/s** | 乒乓合批屏障 + 本地 `LiveIndex` |
| `[12]` **3 节点集群** Follower 200 并发复制写 `Put` | **21.86 ms** | **9,147 ops/s** | `Command::Batch` + 双向流 `StreamAppend` + WAL |
| `[16]` **单机模式** 分段 WAL 200 并发写 `Put` | **9.85 ms** | **20,308 ops/s** | 组提交 CRC32 分段 WAL（单次 `sync_data`） |

本地复现基准测试：
```bash
cargo test --release --test bench_perf -- --ignored --nocapture
```

---

## 功能矩阵

| 模块 | 已支持能力 |
| :--- | :--- |
| **KV 与 MVCC** | `Range`（精确、前缀、`[start, end)`、`[0x00]` 全量、历史 `revision`、`serializable`、排序、`limit`/`more`、`count_only`、`keys_only`、最小/最大 mod & create 修订过滤）、`Put`（`lease`、`prev_kv`、`ignore_value`、`ignore_lease`）、`DeleteRange`（`prev_kv`）、`Txn`（全量 `Compare`、区间 Compare、嵌套事务、重复 Key 校验）、`Compact`（`physical` 与后台分片渐进压缩） |
| **Watch** | 多路复用双向流（`watch_id`）、`Create`/`Cancel`/`Progress`、历史 `start_revision` 无缝追赶（合并区间 `spawn_blocking` 扫盘）、`prev_kv`、`NOPUT`/`NODELETE` 过滤、`progress_notify`、`fragment` 分片、压缩取消、慢消费者自动降级与追平升级 |
| **Lease** | `LeaseGrant`、`LeaseRevoke`（原子级联删除并派发 `DELETE` 事件）、`LeaseKeepAlive` 双向流（与 KV 读锁解耦）、`LeaseTimeToLive`（`keys`）、`LeaseLeases`、`LeaseRevokeBatch` 过期风暴限流、仅脏租约 TTL 检查点、重启宽限 TTL |
| **Raft 集群** | OpenRaft 0.10 共识、Pre-Vote、原生双向流 `StreamAppend`、2/3 对等冷启动、Follower→Leader 透明转发、Follower 本地线性读（`lease` / `read-index`）、动态成员变更（`MemberAdd`/`Remove`/`Update`/`Promote`/`List`）、`MoveLeader`、原子时间点流式快照 |
| **安全与鉴权** | 客户端 TLS / mTLS（`--tls-*`）、节点间 Peer mTLS（`--peer-tls-*`）、Raft 复制的完整 RBAC（`AuthEnable`/`Disable`/`Status`/`Authenticate`、全套 `User*`/`Role*` 接口、PBKDF2-HMAC-SHA256 哈希 + 跨节点无状态 HMAC-SHA256 Token） |
| **生产运维** | 存储配额与 `NOSPACE` 告警（`Maintenance::Alarm`）、按修订数/按时间窗口自动压缩、零临时文件流式 `Maintenance::Snapshot`、`retcd snapshot restore` 恢复命令、`Defragment`、`Hash`/`HashKV`、`grpc.health.v1.Health`、加固 `/healthz` 与含 5 组延迟直方图的 Prometheus `/metrics` |

---

## 快速开始

### 编译

`build.rs` 内置 `protoc-bin-vendored`，编译主程序**无需本机预装 `protoc`**：

```bash
cargo build --release --bin retcd
```

### 1. 单机模式

```bash
./target/release/retcd \
  --listen-addr 127.0.0.1:2379 \
  --metrics-listen-addr 127.0.0.1:2381 \
  --data-dir ./retcd-data
```

### 2. 启动 3 节点 Raft 集群

传入 `--peer-listen-addr` 与 `--initial-cluster` 即可启用多节点 `OpenRaftEngine`：

```bash
CLUSTER="1=http://127.0.0.1:2380,2=http://127.0.0.1:2480,3=http://127.0.0.1:2580"

# 节点 1
./target/release/retcd --name node-1 --cluster-id 42 --member-id 1 \
  --listen-addr 127.0.0.1:2379 --peer-listen-addr 127.0.0.1:2380 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node1 &

# 节点 2
./target/release/retcd --name node-2 --cluster-id 42 --member-id 2 \
  --listen-addr 127.0.0.1:2479 --peer-listen-addr 127.0.0.1:2480 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node2 &

# 节点 3
./target/release/retcd --name node-3 --cluster-id 42 --member-id 3 \
  --listen-addr 127.0.0.1:2579 --peer-listen-addr 127.0.0.1:2580 \
  --initial-cluster "$CLUSTER" --data-dir ./data-node3 &
```

动态扩容第 4 个节点：先调用 `Cluster::MemberAdd`（支持 `is_learner=true/false`）获取分配的 `member_id`，然后以 `--member-id <ID> --peer-listen-addr <ADDR>` 启动新节点（**不传** `--initial-cluster`），Leader 会自动通过流式日志或快照完成同步。

### 3. 从快照文件恢复节点

将通过 `Maintenance::Snapshot` 导出的快照文件恢复到全新数据目录：

```bash
./target/release/retcd snapshot restore backup.snap \
  --data-dir ./restored-data \
  --cluster-id 42 \
  --member-id 1
```

### 4. Prometheus 指标与健康检查

启用 `--metrics-listen-addr` 后提供：
- `GET /healthz`：集群存在活跃 Leader 返回 `200 OK`（`{"health":"true"}`），否则返回 `503`。
- `GET /metrics`：标准 Prometheus 指标与 5 组延迟直方图（`retcd_raft_wal_fsync_duration_seconds`、`retcd_apply_batch_duration_seconds`、`retcd_grpc_range_duration_seconds`、`retcd_grpc_put_duration_seconds`、`retcd_grpc_txn_duration_seconds`）。
- `--listen-addr` 上同时原生提供 `grpc.health.v1.Health`（`Check` / `Watch`）。

---

## 常用配置参数

所有参数均支持同名 `RETCD_*` 环境变量（完整列表可执行 `retcd --help`）：

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--listen-addr` | `127.0.0.1:2379` | 客户端 gRPC 监听地址 |
| `--data-dir` | `./retcd-data` | 持久化数据目录（`retcd.redb` + `wal/`） |
| `--name` | `default` | `MemberList` 中展示的节点名称 |
| `--peer-listen-addr` | _(空)_ | Raft 节点间通信监听地址（设置即开启集群模式） |
| `--initial-cluster` | _(空)_ | 逗号分隔的 `<id>=<peer_url>` 初始集群列表 |
| `--linearizable-read-mode` | `lease` | 线性一致读模式：`lease`（最低延迟）或 `read-index`（法定人数心跳校验） |
| `--metrics-listen-addr` | _(空)_ | 可选 HTTP `/metrics` 与 `/healthz` 监听地址 |
| `--quota-backend-bytes` | `2147483648` (2 GiB) | 存储配额上限，超限自动触发 `NOSPACE` 告警（`0` 关闭） |
| `--db-sync-interval-ms` | `2000` | 后台定期脏刷盘周期（毫秒，`0` 关闭） |
| `--raft-wal-cache-max-bytes` | `67108864` (64 MiB) | Raft WAL 内存缓存上限，超出自动溢出到磁盘冷段按需回读 |
| `--max-inline-value-bytes` | `65536` (64 KiB) | 热索引内联 Value 阈值，更大 Value 仅留磁盘按需水合 |
| `--max-batch-size` | `256` | 单次 `Command::Batch` / Group Commit 最大聚批数 |
| `--auto-compaction-mode` | `revision` | 自动压缩模式：`revision`（按版本数）或 `periodic`（按时间窗口） |
| `--auto-compaction-retention-revisions` | `10000` | `revision` 模式保留版本数（`0` 关闭） |
| `--auto-compaction-retention-secs` | `0` | `periodic` 模式保留秒数 |
| `--compaction-batch-size` | `1024` | 后台渐进物理压缩单次切片 Key 数 |
| `--auth-token-ttl-secs` | `300` | RBAC 签名 Token 有效期（秒） |
| `--tls-cert-path` / `--tls-key-path` / `--tls-client-ca-path` | _(空)_ | 客户端 TLS / mTLS 证书路径 |
| `--peer-tls-cert-path` / `--peer-tls-key-path` / `--peer-tls-ca-path` | _(空)_ | 节点间 Raft Peer mTLS 证书路径 |

---

## 验证与测试

### Rust 全量测试集（31 项）

> 提示：`etcd-client` 开发依赖的构建脚本会调用系统 `protoc`，运行集成测试前请确保已安装 `protobuf`（macOS：`brew install protobuf`；Ubuntu：`apt-get install protobuf-compiler`）。

```bash
cargo clippy --all-targets -- -D warnings
cargo test
```

包含 5 个测试集：
- `tests/etcd_client_compat.rs`（7 项）：KV、Txn CAS/锁、MVCC 压缩、Watch 历史/过滤/进度、Lease 续期与过期、Group Commit 并发、Maintenance/Cluster 接口。
- `tests/raft_cluster.rs`（4 项）：3 节点复制与主节点故障切换、`MoveLeader` + 动态扩容流式快照、全链路 mTLS、2/3 对等冷启动与 `ReadIndex` 模式。
- `tests/property_invariants.rs`（12 项）：基于 `proptest` 的 MVCC/Txn/Watch/渐进压缩/副本确定性收敛属性测试与 WAL 撕裂尾恢复测试。
- `tests/p0_p1_p2_verification.rs`（7 项）：0 字节段修复 + 4 GiB 长度防 OOM + 冷段回读、并发 `apply()` 原子快照、重叠区间 Watch 合并追赶、2,000 步 `OsBTree` 随机模型对拍、单机 WAL 模拟掉电恢复、Slowloris `/metrics` 直方图 + 周期压缩 + 零临时文件流式快照 + CLI 恢复 + 配额告警闭环、3 节点跨节点 RBAC。
- `tests/persistence_recovery.rs`（1 项）：重启后 KV 历史、压缩位点与租约完整恢复。

### 官方 Go `go.etcd.io/etcd/client/v3` v3.5.17 回归测试

直连真实 3 节点 `retcd` 集群的 Follower 节点验证 `clientv3` 全链路及 `concurrency` 分布式锁与选主：

```bash
cd tests/go_compat
RETCD_ENDPOINT=127.0.0.1:2479 go test -count=1 -v ./...
```

---

## 设计边界与权衡说明

- **内存索引边界**：与原生 ETCD 的 `treeIndex` 一致，活跃键索引与未压缩历史版本指针常驻内存（可通过 `--max-inline-value-bytes` 限制大 Value 内存、通过 `--raft-wal-cache-max-bytes` 限制 WAL 内存），适用于服务注册中心与百万级 Key 控制面场景。
- **读一致性模式**：局域网推荐默认的 `--linearizable-read-mode=lease` 获取极致延迟；跨机房或时钟漂移敏感环境建议显式切换 `--linearizable-read-mode=read-index`。
- **协议与磁盘格式范围**：专注原生 gRPC v3 协议（暂不含 HTTP/JSON gRPC-Gateway），快照为 RETCD 自有流式二进制格式（使用内置 `retcd snapshot restore` 恢复，不与 Go `bbolt` 文件格式互通）。

---

## 开源协议

本项目采用双协议授权，你可以任选其一：
- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)
