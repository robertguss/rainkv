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

## Head-to-Head Benchmark: 3-Node `rainkv` vs 3-Node `etcd v3.5.21`

Measured on an 8-vCPU AMD EPYC 9554P Linux host (`benchmarks/run_bench.py`) with both 3-node clusters on localhost TCP, persistent HTTP/1.1 JSON keep-alive connections (`rainkv` `/v1/*` vs `etcd` gRPC-gateway `/v3/kv/*`), durable Raft quorum `fsync` writes, and linearizable Raft `ReadIndex` reads (`etcd` also supports binary gRPC):

| Metric | `rainkv 0.1.0` (`--release`, stripped) | `etcd v3.5.21` |
| --- | --- | --- |
| Binary size | **743 KB** | 22.96 MB |
| 3-node cold start -> leader | **411.6 ms** | 2,573.8 ms |
| Idle RSS (avg / 3-node) | **3.89 MB / 11.68 MB** | 29.30 MB / 87.91 MB |
| Post-load RSS (avg / 3-node) | **4.78 MB / 14.33 MB** | 43.53 MB / 130.59 MB |
| Linearizable `GET` (`c=1`) | **5,375.7 ops/s** (p50 **0.161 ms**, p99 **0.625 ms**) | 1,848.9 ops/s (p50 0.473 ms, p99 1.931 ms) |
| Linearizable `GET` (`c=8`) | **7,489.2 ops/s** (p50 **0.831 ms**, p99 **3.336 ms**) | 2,859.9 ops/s (p50 2.191 ms, p99 8.445 ms) |
| Atomic `CAS` (`c=1`) | 506.2 ops/s (p50 1.793 ms, p99 **4.690 ms**) | 618.7 ops/s (p50 1.300 ms, p99 5.855 ms) |
| Linearizable `PUT` (`c=1`) | 410.1 ops/s (p50 1.883 ms, p99 7.670 ms) | 747.3 ops/s (p50 1.177 ms, p99 4.012 ms) |
| Linearizable `PUT` (`c=8`) | 1,344.2 ops/s (p50 5.456 ms, p99 17.107 ms) | 2,382.2 ops/s (p50 2.744 ms, p99 9.806 ms) |

> **Honest note on write throughput:** `rainkv` currently uses strict sequential persistence-first WAL `fsync` before broadcasting `AppendEntries` (matching its VOPR crash model), whereas `etcd` pipelines leader `fdatasync` in parallel with peer replication and keeps WAL descriptors open across batches. `rainkv` trades that margin for a **31.6x smaller binary**, **9.1x lower RSS**, **6.3x faster 3-node boot**, and **2.6x–2.9x faster linearizable `ReadIndex` reads** with zero GC pauses.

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
