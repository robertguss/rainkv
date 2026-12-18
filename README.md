# rainkv

A zero-GC, deterministic-simulation-verified **distributed Raft consensus KV and coordination engine** written in [Rain](https://github.com/robertguss/rain) (`0.10.0`).

> **Status:** Early pre-1.0 design & bootstrap (`0.1.0-dev`). See [`DESIGN.md`](DESIGN.md) and [`docs/roadmap.md`](docs/roadmap.md) for the locked architecture and milestone plan.

## What `rainkv` Builds

- **Pure Deterministic Raft Core:** Leader election with **Pre-Vote**, Figure 8 commit safety + leader no-op commit, linearizable **ReadIndex** quorum reads (immune to clock skew), and **CRC-32 WAL + atomic log-compaction snapshots** (`InstallSnapshot`).
- **Coordination KV Primitives:** `PUT`, `GET`, `DELETE`, prefix `LIST`, global monotonic revisions, atomic **Compare-And-Swap (`CAS`)**, Raft-replicated **TTL Leases** (for distributed locks), real-time prefix **Watches** (HTTP SSE), and automatic follower-to-leader redirects.
- **Zero-Copy Peer Protocol + Ergonomic Client API:** Binary `wire(le)` + CRC-32 TCP RPC between cluster nodes; HTTP/JSON + SSE + built-in CLI (`rainkv put|get|cas|lease|watch|status|server`) for clients.
- **Deterministic Multi-Node VOPR & Linearizability Proof:** The identical production cluster engine runs inside `rain sim --sanitize` across 3- and 5-node simulated clusters with asymmetric network partitions, packet drops, clock jumps, OOMs, and mid-write torn WAL crashes — verified against a built-in Wing-Gong/Porcupine linearizability oracle and negative mutation controls.

## Quick Verification

```bash
rain check
rain format --check --forbid-comments
RAIN_CHECK_LEAKS=1 rain test --sanitize
```
