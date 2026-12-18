# `rainkv` Implementation Roadmap

All versions follow pre-1.0 SemVer (`0.1.0` -> `0.x.y`). Each milestone receives a focused `/plan` before execution and closes only when all positive, negative, sanitizer, and VOPR exit gates pass.

---

## Milestone 1 — Pure Raft Core, CRC-32 WAL, Snapshots & Deterministic 3/5-Node VOPR

Build the mathematical heart of `rainkv` first and prove it under chaos before touching sockets or HTTP.

- [ ] `src/crc32.rain` & `src/wire_proto.rain`: IEEE 802.3 CRC-32 and `wire(le)` binary codecs for Raft RPCs, WAL records, snapshots, and KV commands.
- [ ] `src/wal.rain`: Append-only CRC-32 Raft WAL (`HardState`, entries, conflict truncation, torn-tail discard, atomic snapshot write/rename + post-snapshot truncation dominance).
- [ ] `src/kv_store.rain`: Deterministic KV state machine (`PUT`, `GET`, `DELETE`, prefix `LIST`, `CAS`, leases, monotonic revisions, watch log, snapshot encode/decode, deterministic state hash).
- [ ] `src/raft.rain`: Pure deterministic Raft state machine (Pre-Vote, election, Figure 8 commit safety, leader no-op commit, conflict-term fast backtrack, `ReadIndex` quorum verification, `InstallSnapshot`, Raft-replicated lease expiration).
- [ ] `src/linearizability.rain` & `src/sim_vopr.rain`: Built-in Wing-Gong/Porcupine linearizability checker + 3- and 5-node simulated cluster with asymmetric partitions, packet drop/reorder, leader crash/restart, clock jumps, OOM, and torn WAL recovery.
- **Exit Gate:**
  - `RAIN_CHECK_LEAKS=1 rain test --sanitize` passes all unit tests (`0` leaks).
  - `rain sim --jobs 8 --seeds 500 --max-events 65536 --max-file-bytes 2097152 --faults files,clock,oom,crash --rate 10 --sanitize src/sim_vopr.rain` passes `500/500` seeds with `0` split-brain, `0` stale reads, `0` state-hash divergences, and `0` leaks.
  - `3/3` negative mutation controls (Figure 8 bug, stale ReadIndex, disabled WAL CRC) fail loudly in VOPR + linearizability oracle.

---

## Milestone 2 — Live `Evented` Peer TCP Transport, HTTP/JSON + SSE API & CLI

Wire the verified Raft + WAL + KV core onto live `Evented` TCP sockets and expose the ergonomic developer surface.

- [ ] `src/node.rain`: Live multi-task node driver (`Cown`/`when` + `Evented` TCP peer mesh with persistent framed `wire(le)` connections, automatic reconnect, heartbeat/election timers, batched WAL fsync).
- [ ] `src/http_api.rain`: HTTP/1.1 + JSON API (`/v1/kv/*`, `/v1/keys`, `/v1/cas`, `/v1/leases/*`, `/v1/status`), SSE `/v1/watch` streaming, and `307` follower-to-leader redirects.
- [ ] `src/cli.rain` & `src/main.rain`: Full `rainkv` binary (`server`, `put`, `get`, `del`, `list`, `cas`, `lease`, `watch`, `status`) with transparent follower redirect & endpoint failover.
- **Exit Gate:**
  - End-to-end live 3-node cluster integration suite passes (`PUT`/`GET`/`DELETE`/`LIST`/`CAS`/TTL lease expiry/SSE watch/follower redirect) under ASan/UBSan + `RAIN_CHECK_LEAKS=1`.
  - Live `kill -9` chaos script kills active leaders mid-load across 3-node cluster with `0` lost acknowledged writes, automatic failover, and clean recovery after node restart + snapshot catch-up.

---

## Milestone 3 — Head-to-Head `etcd` Benchmarks, Release Packaging (`v0.1.0`) & Rain Showcase

Prove performance, ship native binaries, and put `rainkv` in front of external engineers.

- [ ] `benchmarks/run_bench.py`: Reproducible head-to-head benchmark comparing 3-node `rainkv` (`--release`) vs 3-node `etcd` on linearizable `PUT`/`GET`/`CAS` throughput, p50/p99 tail latency, steady-state RSS, cold start, and binary size.
- [ ] GitHub Actions CI + release workflow (`aarch64-macos` + `x86_64-linux` tarballs + `SHA256SUMS.txt`), `v0.1.0` GitHub Release, and Homebrew formula in `robertguss/homebrew-tap`.
- [ ] Add `rainkv` to `robertguss/rain` README showcase alongside `drain` and `raindb`.

---

## Future (`v0.2+` — Deferred)

- Dynamic cluster membership changes (Joint Consensus add/remove nodes at runtime).
- Peer & client mTLS via Rain's audited OpenSSL 3 FFI kit.
- Multi-Raft key-range sharding.
- Live editorial web cluster status & chaos-demo UI.
