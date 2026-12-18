# `rainkv` Design Specification (`v0.1.0`)

## 1. Purpose & Audience

`rainkv` is a single-binary, zero-GC **distributed Raft consensus KV and coordination engine** written in pure Rain (`0.10.0`, zero external C dependencies).

It is designed for two complementary goals:
1. **Practical distributed coordination:** Provide an `etcd`-style strongly consistent KV store (`PUT`, `GET`, `DELETE`, prefix `LIST`, atomic `CAS`, Raft-replicated TTL leases, and live SSE watches) with predictable sub-millisecond tail latency and tiny RSS memory (no Go GC pauses).
2. **Flagship proof of Rain's deterministic verification model:** Run the **exact same production Raft, WAL, snapshot, and state-machine code** both over real `Evented` TCP sockets in live multi-process clusters and inside `rain sim` across 3- and 5-node clusters under asymmetric network partitions, packet drops, clock jumps, OOMs, and mid-write torn WAL crashes — verified by a built-in linearizability checker.

---

## 2. Core Architectural Principles

1. **Pure State-Machine Consensus Core (`src/raft.rain`):**
   - Inspired by `etcd-io/raft` and TigerBeetle VOPR, the Raft consensus core performs **zero direct network or disk I/O**.
   - Every transition is a pure deterministic step: `raft_step(inout node, read event) -> Outbox` producing outgoing peer RPC messages, WAL persistence directives, committed entries to apply, and pending `ReadIndex` completions.
   - Because all I/O and clocks enter through Rain's lexical effects (`Net`, `Files`, `Clock`, `Signal`) at the outer node driver layer, the identical node engine runs natively and inside `rain sim` with zero `#ifdef` divergence.
2. **Safety Over Clock Assumptions:**
   - Linearizable reads use **Raft `ReadIndex`** (quorum heartbeat confirmation + waiting for `last_applied >= read_index`) rather than clock-dependent leader leases, eliminating stale-read bugs under `rain sim --faults clock` jumps.
   - Newly elected leaders immediately append and replicate a **no-op entry in their own term** before answering any `ReadIndex` request (preventing the subtle `etcd-io/raft` pre-commit stale-read bug and satisfying Raft Figure 8 commit safety).
   - Lease TTL expiration is driven deterministically through Raft leader tick proposals replicated through the log, ensuring every replica expires leases at the exact same log index.
3. **Crash-Safe Storage (`src/wal.rain`, `src/snapshot.rain`):**
   - Append-only **CRC-32 framed WAL** storing `HardState` (`current_term`, `voted_for`), log entries, and truncation/conflict markers.
   - Atomic **log compaction snapshots** (`write temp -> fsync -> atomic rename`) with explicit snapshot boundary metadata (`last_included_index`, `last_included_term`).
   - Recovery strictly enforces snapshot-dominance: any WAL entry with `index <= snapshot.last_included_index` or conflicting term is discarded, preventing post-crash resurrection of stale log entries across snapshot boundaries.
4. **Rain `0.10.0` Native Craft:**
   - Zero-copy `wire(le)` structs for peer RPC headers, WAL frame headers, and snapshot headers.
   - `errdefer` for flat, zero-pyramid initialization of multi-resource `linear struct`s (`Wal`, `Node`, `Cluster`).
   - `match read` for zero-clone pattern matching over Raft messages, log commands, and client requests.
   - `Cown` + `when` for deadlock-free multi-task node state coordination.

---

## 3. Protocol & Interface Design

### 3.1 Peer-to-Peer Raft Wire Protocol (`src/rpc.rain`)
- Binary little-endian framing (`wire(le)` header: `magic[4]`, `version: u16`, `msg_type: u16`, `payload_len: u32`, `crc32: u32`).
- Message types:
  - `PreVoteReq` / `PreVoteResp` (prevents partitioned nodes from inflating terms on heal)
  - `RequestVoteReq` / `RequestVoteResp`
  - `AppendEntriesReq` / `AppendEntriesResp` (batched entries + conflict term/index fast backtrack)
  - `InstallSnapshotReq` / `InstallSnapshotResp` (chunked or full state snapshot transfer)
  - `HeartbeatReadReq` / `HeartbeatReadResp` (tagged with `read_ctx_id` for `ReadIndex` quorum confirmation)

### 3.2 Client HTTP/JSON + SSE API (`src/http_api.rain`)
Clean REST/JSON over HTTP/1.1 (`std.Http`) with automatic `307 Temporary Redirect` (plus `X-RainKV-Leader` header) when a write or linearizable read hits a follower:

| Method & Path | Semantics |
|---|---|
| `PUT /v1/kv/{key}` | Linearizable write (`{"value": "...", "lease_id": 0}`) -> `{"revision": N, "term": T}` |
| `GET /v1/kv/{key}` | Linearizable `ReadIndex` read -> `{"key": ..., "value": ..., "mod_revision": N, "lease_id": L}` (`404` if absent) |
| `DELETE /v1/kv/{key}` | Linearizable delete -> `{"deleted": true, "revision": N}` |
| `GET /v1/keys?prefix=P&limit=N` | Linearizable prefix scan sorted lexicographically |
| `POST /v1/cas` | Atomic Compare-And-Swap (`key`, `expected_rev` or `expected_value`, `value`, optional `lease_id`) -> `{"swapped": bool, "revision": N}` |
| `POST /v1/leases` | Grant TTL lease (`{"ttl_ms": 10000}`) -> `{"lease_id": L, "ttl_ms": 10000}` |
| `POST /v1/leases/{id}/keepalive` | Renew lease TTL |
| `DELETE /v1/leases/{id}` | Revoke lease and atomically delete attached keys |
| `GET /v1/watch?prefix=P&from_rev=R` | Server-Sent Events (`text/event-stream`) streaming `PUT`/`DELETE`/`EXPIRE` events from revision `R` |
| `GET /v1/status` | Node role (`leader`/`follower`/`candidate`), term, commit/applied index, leader URL, snapshot index, peer health |

### 3.3 Built-in CLI (`src/cli.rain`, `src/main.rain`)
Single native binary `rainkv` supporting:
- `rainkv server --id 1 --data /tmp/n1 --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003 --http 127.0.0.1:8001`
- `rainkv put <key> <value> [--lease ID] [--endpoints ...]`
- `rainkv get <key> [--endpoints ...]`
- `rainkv del <key> [--endpoints ...]`
- `rainkv list [prefix] [--endpoints ...]`
- `rainkv cas <key> <expected> <new_value> [--lease ID] [--endpoints ...]`
- `rainkv lease grant <ttl_ms> | keepalive <id> | revoke <id>`
- `rainkv watch <prefix> [--from-rev N]`
- `rainkv status [--endpoints ...]`

The CLI automatically follows follower redirects (`307`) and retries across configured `--endpoints` on leader failover.

---

## 4. Module Layout (`src/`)

| Module | Responsibility |
|---|---|
| `src/crc32.rain` | IEEE 802.3 CRC-32 checksums for WAL frames, snapshots, and peer RPC packets |
| `src/wire_proto.rain` | `wire(le)` binary encoding/decoding for Raft RPCs, WAL records, snapshots, and Raft commands |
| `src/wal.rain` | Crash-safe append-only Raft WAL (`HardState`, log entries, conflict truncation, torn-tail discard, atomic snapshot compaction) |
| `src/kv_store.rain` | Deterministic KV state machine (revisions, `PUT`/`GET`/`DELETE`/`LIST`/`CAS`, leases, watch ring buffer, snapshot encode/decode, deterministic state hash) |
| `src/raft.rain` | Pure deterministic Raft state machine (Pre-Vote, election, Figure 8 commit rule, leader no-op, conflict backtrack, `ReadIndex`, `InstallSnapshot`, lease tick) |
| `src/node.rain` | Live node runtime driver connecting `raft.rain`, `wal.rain`, `kv_store.rain`, `Evented` peer TCP transport, and HTTP/SSE client server |
| `src/http_api.rain` | HTTP/1.1 + JSON + SSE request parsing, response encoding, and `307` leader redirect handling |
| `src/cli.rain` | Client subcommands with automatic redirect/failover retry |
| `src/linearizability.rain` | Built-in Wing-Gong / Porcupine backtracking linearizability checker over recorded client call/return histories |
| `src/sim_vopr.rain` | 3- and 5-node deterministic VOPR cluster simulator driving `raft.rain` + `wal.rain` + `kv_store.rain` under partitions, drops, reordering, clock jumps, OOM, and torn WAL crashes |
| `src/main.rain` | Entry point and OS capability handlers (`Net`, `Files`, `Clock`, `Env`, `Stdio`, `Entropy`, `Signal`) |

---

## 5. Verification & Invariants Strategy

Every milestone is verified under ASan/UBSan + `RAIN_CHECK_LEAKS=1` (`0` leaks) and strict zero-comment formatting (`rain format --check --forbid-comments`).

### Core Safety & Liveness Invariants Checked on Every VOPR Seed
1. **Election Safety:** At most one leader elected per term across all nodes.
2. **Log Matching & Leader Completeness:** Any two entries with the same `(index, term)` have identical commands and identical prefixes; every committed entry is present in every future leader's log.
3. **State Machine Equivalence:** All caught-up nodes at the same applied index produce an identical deterministic state-machine hash (`kv_store_hash`).
4. **Strict Linearizability (`linearizability.rain`):** Every client `PUT`, `GET`, `DELETE`, and `CAS` history recorded across concurrent clients during partitions, leader kills, and torn WAL recoveries satisfies linearizability against the sequential KV model (including uncertain/timed-out writes that may or may not have taken effect).
5. **Negative Mutation Controls:** Automated tests deliberately break (a) Figure 8 commit rule, (b) `ReadIndex` quorum check, and (c) WAL torn-tail CRC check — proving our VOPR suite and linearizability oracle catch all 3 bugs immediately (`fail-loud` proof, never verification theater).

### Live Cluster Chaos & Benchmark Suite (`benchmarks/`)
- Live multi-process 3-node cluster failover test: sustained client load while running `kill -9` on the active leader -> verify automatic re-election, `0` lost acknowledged writes, and linearizable history.
- Head-to-head benchmark vs `etcd`: throughput (`ops/sec`), p50/p99 latency (`ms`), steady-state RSS (`MB`), cold-start time (`ms`), and binary size (`KB`).

---

## 6. Explicit Non-Goals & `v0.2+` Deferrals

To keep `v0.1.0` rock-solid with minimum error surface, the following are explicitly deferred:
- **Dynamic membership changes (Joint Consensus add/remove peers at runtime):** `v0.1.0` runs static 1-, 3-, or 5-node clusters configured via `--peer` flags.
- **Multi-Raft key-range sharding:** `v0.1.0` operates a single Raft consensus group (identical to `etcd`).
- **Peer/Client mTLS:** Deferred to `v0.2` via Rain's audited OpenSSL 3 FFI kit.
- **Browser UI dashboard:** Deferred to `v0.2` after core consensus, VOPR proofs, and `etcd` benchmarks are published.
- **Windows support:** Targets macOS (Apple Silicon) and Linux only.
