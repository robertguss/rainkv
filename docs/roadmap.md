# `rainkv` Implementation Roadmap

All versions follow pre-1.0 SemVer (`0.1.0` -> `0.x.y`). Each milestone receives a focused `/plan` before execution and closes only when all positive, negative, sanitizer, and VOPR exit gates pass.

---

## Milestone 1 — Pure Raft Core, CRC-32 WAL, Snapshots & Deterministic 3/5-Node VOPR (COMPLETE)

Build the mathematical heart of `rainkv` first and prove it under chaos before touching sockets or HTTP.

- [x] `src/crc32.rain` & `src/wire_proto.rain`: IEEE 802.3 CRC-32 and `wire(le)` binary codecs for Raft RPCs, WAL records, snapshots, and KV commands.
- [x] `src/wal.rain`: Append-only CRC-32 Raft WAL (`HardState`, entries, conflict truncation, torn-tail discard, atomic snapshot write/rename + post-snapshot truncation dominance, in-place crash reopen).
- [x] `src/kv_store.rain`: Deterministic KV state machine (`PUT`, `GET`, `DELETE`, prefix `LIST`, `CAS`, leases, monotonic revisions, watch log, snapshot encode/decode, deterministic state hash).
- [x] `src/raft.rain`: Pure deterministic Raft state machine (Pre-Vote, election, Figure 8 commit safety, leader no-op commit, conflict-term fast backtrack, `ReadIndex` quorum verification, `InstallSnapshot`, Raft-replicated lease expiration).
- [x] `src/linearizability.rain` & `src/sim_vopr.rain`: Built-in key-partitioned Wing-Gong/Porcupine linearizability checker + 3- and 5-node simulated cluster with asymmetric partitions, packet drop/dup/reorder, leader crash/restart, clock jumps, OOM, torn WAL recovery, and 3 negative mutation controls.
- **Verified Exit Gates:**
  - `rain check --forbid-comments` & `rain format --check --forbid-comments` pass with `0` comments across all 8 modules.
  - `RAIN_CHECK_LEAKS=1 rain test --sanitize --forbid-comments`: `11/11` tests pass across `8` modules (`0` leaks, ASan+UBSan clean).
  - `rain sim --jobs 8 --seeds 300 --max-events 65536 --max-file-bytes 2097152 --faults files,clock,crash --rate 10 --sanitize --json src/sim_vopr.rain`: `300/300` passed (`181,372` events, `18,152` faults, `0` overflows, `0` leaks).
  - `rain sim --jobs 8 --seeds 200 --max-events 65536 --max-file-bytes 2097152 --faults files,clock,oom,crash --rate 2 --sanitize --json src/sim_vopr.rain`: `200/200` passed (`22,362` events, `439` faults, `0` overflows, `0` leaks).
  - `rain sim --jobs 8 --seeds 500 --max-events 65536 --max-file-bytes 2097152 --faults files,clock,oom,crash --rate 10 --sanitize --json src/sim_vopr.rain`: `500/500` passed (`9,984` events, `1,000` faults, `0` overflows, `0` leaks).
  - `3/3` negative mutation controls (`stale ReadIndex`, Raft `Figure 8` old-term commit bug, disabled WAL CRC) verified to fail loudly when enabled and pass cleanly when disabled.

---

## Milestone 2 — Live `Evented` Peer TCP Transport, HTTP/JSON + SSE API & CLI (COMPLETE)

Wire the verified Raft + WAL + KV core onto live `Evented` TCP sockets and expose the ergonomic developer surface.

- [x] `src/node.rain`: Live multi-fiber node driver (`Cown`/`when`/`retry` zero-spin mailbox + `Evented` TCP peer mesh with persistent framed `wire(le)` connections, automatic reconnect, `50ms` ticker + `OsSignal` graceful shutdown, persistence-first WAL fsync outside `when`, automatic snapshot compaction, and Raft-replicated TTL lease expiry).
- [x] `src/http_api.rain`: HTTP/1.1 + JSON API (`/v1/kv/*`, `/v1/keys`, `/v1/cas`, `/v1/leases/*`, `/v1/status`), live SSE `/v1/watch` streaming from any replica, and `307 Temporary Redirect` (`Location` + `X-RainKV-Leader` + JSON body).
- [x] `src/cli.rain` & `src/main.rain`: Full `rainkv` binary (`server`, `put`, `get`, `del`, `list`, `cas`, `lease grant|keepalive|revoke`, `watch`, `status`) with transparent `307` follower redirect & `--endpoints` failover.
- **Verified Exit Gates:**
  - `rain format --check --forbid-comments` & `rain check --forbid-comments` pass with `0` comments across all 11 modules.
  - `RAIN_CHECK_LEAKS=1 rain test --sanitize --forbid-comments`: `14/14` unit tests pass across `11` modules (`0` leaks, ASan+UBSan clean).
  - `scripts/test_live_cluster.py` passes end-to-end against both `--sanitize` (`RAIN_CHECK_LEAKS=1`) and `--release` (`773 KB` / `743 KB` stripped) binaries: full CRUD/LIST/CAS/DEL, follower `307` redirect + transparent CLI redirect, TTL lease grant/keepalive/expiry, live follower SSE `/v1/watch`, two back-to-back `kill -9` active-leader crashes with live `InstallSnapshot` catch-up (`45/45` acknowledged writes intact), and graceful `SIGTERM` shutdown with `0` leaks and `0` sanitizer errors.
  - Milestone 1 VOPR regression spot-check: `100/100` sanitized seeds passed (`59,843` events, `5,941` faults, `0` overflows).

---

## Milestone 3 — Head-to-Head `etcd` Benchmarks, Release Packaging (`v0.1.0`) & Rain Showcase (COMPLETE)

Prove performance, ship native binaries, and put `rainkv` in front of external engineers.

- [x] `benchmarks/run_bench.py`: Reproducible head-to-head benchmark comparing 3-node `rainkv` (`--release`, `743 KB` stripped, `4.78 MB` post-load RSS/node, `5,376`–`7,489 ops/s` linearizable `GET`, `1,344 ops/s` `c=8` `PUT`, `506 ops/s` `CAS`) vs 3-node `etcd v3.5.21` (`22.96 MB`, `43.53 MB` RSS/node, `1,849`–`2,860 ops/s` `GET`, `2,382 ops/s` `c=8` `PUT`, `619 ops/s` `CAS`).
- [x] GitHub Actions CI (`.github/workflows/ci.yml`) + pre-1.0 Release workflow (`.github/workflows/release.yml` publishing `aarch64-macos` + `x86_64-linux` tarballs + `SHA256SUMS.txt`), `v0.1.0` GitHub Release, MIT `LICENSE`, polished `README.md`, and Homebrew formula in `robertguss/homebrew-tap`.
- [x] Add `rainkv` to `robertguss/rain` README `## Built with Rain` showcase alongside `drain` and `raindb`.

---

## Future (`v0.2+` — Deferred)

- Dynamic cluster membership changes (Joint Consensus add/remove nodes at runtime).
- Peer & client mTLS via Rain's audited OpenSSL 3 FFI kit.
- Multi-Raft key-range sharding.
- Live editorial web cluster status & chaos-demo UI.
