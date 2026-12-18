# rainkv

A zero-GC, deterministic-simulation-verified **distributed Raft consensus KV and coordination engine** written from scratch in pure [Rain](https://github.com/robertguss/rain) (`0.10.0`, `8,302` LOC, `11` modules, zero external C dependencies).

Inspired by [`etcd`](https://etcd.io) and [TigerBeetle VOPR](https://github.com/tigerbeetle/tigerbeetle), `rainkv` runs the **exact same production Raft, CRC-32 WAL, snapshot, and KV state-machine code** both over live `Evented` (`epoll`/`kqueue`) TCP sockets and inside `rain sim` deterministic multi-node chaos simulation — verified by a built-in Wing-Gong/Porcupine linearizability oracle and negative mutation controls.

---

## Install

### Homebrew (macOS Apple Silicon & Linux)

```bash
brew install robertguss/tap/rainkv
rainkv --version
```

### Build from Source

Requires [Rain `0.10.0+`](https://github.com/robertguss/rain):

```bash
git clone https://github.com/robertguss/rainkv.git
cd rainkv
rain build --release -o rainkv src/main.rain
./rainkv --version
```

---

## 60-Second 3-Node Local Cluster

Start three nodes in separate terminals (or backgrounded):

```bash
rainkv server --id 1 --data /tmp/rk1 --http 127.0.0.1:8001 \
  --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003 &

rainkv server --id 2 --data /tmp/rk2 --http 127.0.0.1:8002 \
  --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003 &

rainkv server --id 3 --data /tmp/rk3 --http 127.0.0.1:8003 \
  --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003 &
```

Use the built-in CLI (automatically follows `307` follower redirects and fails over across `--endpoints`):

```bash
EPS=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003

rainkv status --endpoints "$EPS"
rainkv put /cfg/db postgres://primary --endpoints "$EPS"
rainkv get /cfg/db --endpoints "$EPS"
rainkv list /cfg/ --endpoints "$EPS"
rainkv cas /cfg/db postgres://primary postgres://replica --endpoints "$EPS"

# Raft-replicated TTL leases (distributed locks / ephemeral keys)
rainkv lease grant 5000 --endpoints "$EPS"
rainkv put /locks/job1 node-a --lease <LEASE_ID> --endpoints "$EPS"

# Live Server-Sent Events (SSE) watch stream (works from any leader or follower)
rainkv watch /cfg/ --endpoints 127.0.0.1:8002
```

---

## Head-to-Head Benchmark: 3-Node `rainkv 0.1.1` vs 3-Node `etcd v3.5.21`

Measured on an isolated 4-vCPU AMD EPYC 9554P Linux VM (`0.00` idle load) with both 3-node clusters on localhost TCP, persistent HTTP/1.1 JSON keep-alive connections (`rainkv` `/v1/*` vs `etcd` gRPC-gateway `/v3/kv/*`), durable Raft quorum `fsync` writes, and linearizable Raft `ReadIndex` reads (`etcd` also supports binary gRPC):

| Metric | `rainkv 0.1.1` (`--release`, stripped) | `etcd v3.5.21` |
| --- | --- | --- |
| Binary size | **739 KB** (`31.8x` smaller) | 22.96 MB |
| 3-node cold start -> leader | **288.3 ms** (`7.7x` faster) | 2,232.8 ms |
| Idle RSS (avg / 3-node) | **3.69 MB / 11.06 MB** (`7.9x` lower) | 28.98 MB / 86.95 MB |
| Post-load RSS (avg / 3-node) | **6.49 MB / 19.46 MB** (`7.5x` lower) | 48.89 MB / 146.68 MB |
| Linearizable `GET` (`c=1`) | **5,249.6 ops/s** (p50 **0.171 ms**, p99 **0.480 ms**) | 2,435.0 ops/s (p50 0.383 ms, p99 0.798 ms) |
| Linearizable `GET` (`c=8`) | **8,739.8 ops/s** (p50 **0.738 ms**, p99 **2.995 ms**) | 5,115.7 ops/s (p50 1.380 ms, p99 4.095 ms) |
| Linearizable `GET` (`c=32`) | **8,875.0 ops/s** (p50 **2.568 ms**, p99 **11.430 ms**) | 6,445.8 ops/s (p50 3.954 ms, p99 13.971 ms) |
| Linearizable `PUT` (`c=1`) | 1,087.9 ops/s (p50 0.884 ms, p99 **1.696 ms**) | **1,133.5 ops/s** (p50 **0.800 ms**, p99 2.471 ms) |
| Linearizable `PUT` (`c=32`) | 3,088.5 ops/s (p50 **5.993 ms**, p99 35.858 ms) | **4,462.3 ops/s** (p50 6.113 ms, p99 **15.798 ms**) |

> **Honest note on write scaling:** `v0.1.1` keeps a persistent streaming WAL file descriptor (`file_write_chunk` + `file_sync_fd`), overlaps leader `fsync` with follower `AppendEntries` broadcast (Ongaro §10.2.1), and batches concurrent `ReadIndex` rounds—bringing `c=1` `PUT` within 4% of `etcd` (with **31% lower p99**) and `c=32` `PUT` to **3,089 ops/s** (with lower `p50`). `etcd` still leads peak concurrent write throughput via pipelined `next_index` and parallel follower `fdatasync`. Even a **5-node `rainkv` cluster** (`30.4 MB` total post-load RSS) uses less memory than a **single `etcd` node** (`48.9 MB`).

Reproduce locally:

```bash
rain build --release -o /tmp/rainkv-rel src/main.rain
strip -s /tmp/rainkv-rel
python3 benchmarks/run_bench.py --rainkv-bin /tmp/rainkv-rel
```

---

## Architecture & Verification

- **Pure Raft Core (`src/raft.rain`):** Pre-Vote, Figure 8 commit safety, leader term no-op commit, conflict-term fast backtrack, quorum-confirmed `ReadIndex` (never relies on wall-clock leases), `InstallSnapshot`, and group-commit proposal batching.
- **Crash-Safe Storage (`src/wal.rain`, `src/crc32.rain`, `src/wire_proto.rain`):** IEEE 802.3 CRC-32 framed WAL (`wire(le)` headers), torn-tail discard + rewrite, atomic snapshot rename compaction, and snapshot-dominance replay (immune to post-snapshot entry resurrection).
- **Coordination State Machine (`src/kv_store.rain`):** `PUT`, `GET`, `DELETE`, sorted prefix `LIST`, atomic `CAS`, Raft-replicated TTL leases, watch ring buffer, canonical snapshots, and deterministic cross-replica `kv_state_hash`.
- **Zero-Spin `Evented` Runtime (`src/node.rain`, `src/http_api.rain`, `src/cli.rain`):** Single-owner Raft Core Fiber driven by `Cown`/`when`/`retry` mailboxes (`0` OS I/O inside `when`), persistent reconnecting TCP peer mesh, HTTP/1.1 keep-alive JSON API, live SSE `/v1/watch`, and `307` follower redirects.

### Verification Gates

```bash
# Format, zero-comment enforcement, and ASan/UBSan + leak-checked unit suite (14/14 across 11 modules)
rain format --check --forbid-comments
rain check --forbid-comments
RAIN_CHECK_LEAKS=1 rain test --sanitize --forbid-comments

# Deterministic 3-node & 5-node VOPR chaos simulation (1,000/1,000 sanitized seeds verified, 0 leaks)
rain sim --jobs 8 --seeds 300 --max-events 65536 --max-file-bytes 2097152 \
  --faults files,clock,crash --rate 10 --sanitize --json src/sim_vopr.rain
rain sim --jobs 8 --seeds 200 --max-events 65536 --max-file-bytes 2097152 \
  --faults files,clock,oom,crash --rate 2 --sanitize --json src/sim_vopr.rain

# Live 3-node cluster integration + back-to-back kill -9 leader chaos (0 lost writes, 0 leaks)
rain build --sanitize -o /tmp/rainkv-asan src/main.rain
python3 scripts/test_live_cluster.py --bin /tmp/rainkv-asan
```

All **3 negative mutation controls** (`stale ReadIndex`, Raft `Figure 8` old-term commit bug, and disabled WAL CRC) are verified inline in `src/sim_vopr.rain` to fail loudly when enabled and pass cleanly when fixed.

See [`DESIGN.md`](DESIGN.md) and [`docs/roadmap.md`](docs/roadmap.md) for protocol specs and post-`v0.1.0` roadmap.

## License

[MIT](LICENSE)
