# AGENTS.md

Working guidelines for AI agents building **`rainkv`** in Rain (`>= 0.10.0`).

## Authority Order

1. [`DESIGN.md`](DESIGN.md) — Locked architecture, Raft & linearizability invariants, wire protocols, and explicit `v0.2+` deferrals.
2. [`docs/roadmap.md`](docs/roadmap.md) — Phased implementation milestones and exit gates.

## Coding & Verification Rules

- **Zero code comments** in every `.rain` and `.py` source file (`rain format --check --forbid-comments`). Capture architecture and invariants in `DESIGN.md`, executable assertions, and commit messages.
- **Rain `0.10.0` idioms:** Use `errdefer` for flat fallible linear resource initialization, `match read` for zero-copy borrowed sum-type inspection, `wire(le)` structs for binary peer RPC and WAL headers, and `with ... close` / `defer` for deterministic zero-leak cleanup.
- **Zero repo build bloat:** Keep build outputs and temporary data in `/tmp` or `~/.cache/rain`.
- **Irrefutable verification:** Every milestone requires positive and negative automated tests executed under `RAIN_CHECK_LEAKS=1 rain test --sanitize`, deterministic multi-node `rain sim --sanitize` VOPR runs (with `--max-events` and `--max-file-bytes`), and negative mutation controls proving the linearizability and Raft safety oracles catch real injected bugs.
- **Pre-1.0 SemVer:** `0.1.0` -> `0.x.y` (never bump to `1.0.0` without explicit human approval).
