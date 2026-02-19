# GallDB Parity Roadmap (vs AcornDB)

## Goal

Close the highest-impact capability gaps found between `galldb` and `acorndb` while preserving Gall's current stability (`cargo test --workspace` currently green).

## Prioritization

- `P0`: Direct parity blockers that affect platform capability and integration surface.
- `P1`: Important feature parity and operational enhancements.
- `P2`: Polish, UX, and advanced ecosystem parity.

## P0 (Parity Blockers)

### P0.1 Dynamic trunk registry ("Nursery")

**Gap**
- Acorn supports runtime trunk discovery/factory creation. Gall currently does not.

**Scope**
- Add `Nursery`-style registry to Gall core.
- Add `TrunkFactory` and `TrunkMetadata` abstractions.
- Enable runtime trunk creation by type id + config map.
- Register built-in factories (memory/file/docstore/git + optional crate-provided factories).

**Implementation Targets**
- `crates/gall/src/nursery.rs` (new)
- `crates/gall/src/trunk.rs` (factory metadata/types)
- `crates/gall/src/lib.rs` (prelude exports)
- Optional integration in:
  - `crates/gall-rdbms`
  - `crates/gall-cloud`
  - `crates/gall-datalake`
  - `crates/gall-cli`

**Acceptance Criteria**
- Can list available trunk types at runtime.
- Can instantiate trunk by id from config.
- CLI command to print trunk catalog.
- Tests for registration, duplicate registration protection, config validation, and dynamic instantiation.

### P0.2 Sync surface parity: branch capabilities + conflict-aware propagation

**Gap**
- Gall branch model is minimal; Acorn includes branch capabilities, batching hooks, and sync conflict direction behavior.

**Scope**
- Extend `Branch<T>` with capability flags and optional batch flush hooks.
- Add sync conflict direction controls (`prefer local`, `prefer remote`, `judge`).
- Extend leaf model to include conflict events (e.g. `Squabble`) where needed.
- Ensure tangle logic can apply conflict strategy instead of naive overwrite semantics.

**Implementation Targets**
- `crates/gall/src/sync/branch.rs`
- `crates/gall/src/sync/leaf.rs`
- `crates/gall/src/sync/tangle.rs`
- `crates/gall/src/tree.rs` (conflict-aware stash path integration)

**Acceptance Criteria**
- Branch capability checks govern which operations are emitted/accepted.
- Tangle supports explicit conflict direction and default-judge mode.
- Regression tests cover local/remote-preferred conflict outcomes in sync flows.

### P0.3 Grove orchestration parity

**Gap**
- Gall `Grove` is currently registry/stats only; Acorn provides mesh orchestration methods (`EntangleAll`, `ShakeAll`, etc.).

**Scope**
- Add grove-level sync orchestration APIs over registered trees.
- Add grove-level connection lifecycle management.
- Keep generic/type-safe boundaries explicit.

**Implementation Targets**
- `crates/gall/src/grove.rs`
- `crates/gall/src/sync/mesh.rs` (reuse/expand)

**Acceptance Criteria**
- API supports:
  - entangle tree/tree
  - entangle all compatible trees in grove
  - sync/shake all
  - detangle lifecycle cleanup
- Integration tests cover multi-tree mesh behavior and idempotency.

### P0.4 SQL Server trunk support

**Gap**
- Acorn supports SQL Server; Gall currently supports SQLite/Postgres/MySQL only.

**Scope**
- Add `SqlServerTrunk` in `gall-rdbms`.
- Implement stash/crack/toss/list/crack_all + capabilities.
- Follow current Gall RDBMS patterns and feature-gating.

**Implementation Targets**
- `crates/gall-rdbms/src/sqlserver.rs` (new)
- `crates/gall-rdbms/src/lib.rs`
- `crates/gall-rdbms/Cargo.toml`
- Tests in `crates/gall-rdbms/tests/`

**Acceptance Criteria**
- Feature-flagged SQL Server backend compiles and passes trunk conformance tests.
- Capability flags accurately reflect behavior.

### P0.5 Network discovery for canopy/mesh bootstrap

**Gap**
- Acorn supports UDP network discovery and auto-connect; Gall has mesh coordinator but no discovery subsystem.

**Scope**
- Add optional discovery module (UDP broadcast/listen, discovered-node tracking).
- Add CLI entrypoints for discovery/mesh bootstrap.
- Keep disabled by default and feature-gated.

**Implementation Targets**
- `crates/gall/src/sync/discovery.rs` (new, feature-gated)
- `crates/gall-cli/src/main.rs`
- Optional canopy hooks in `crates/gall-canopy`

**Acceptance Criteria**
- Nodes can discover peers on LAN and report discovered endpoints.
- Optional auto-entangle mode for same-type trees.
- Tests for discovery message parsing, stale-node eviction, and connect orchestration.

## P1 (Important Enhancements)

### P1.1 Brotli compression support

**Scope**
- Add `BrotliProvider` implementing `CompressionProvider`.
- Feature-gate to avoid mandatory dependency.

**Targets**
- `crates/gall/src/compression.rs`
- `crates/gall/Cargo.toml`

**Acceptance**
- Roundtrip tests for gzip and brotli providers.

### P1.2 Datalake parity improvements

**Scope**
- Add partition strategy abstractions for Parquet trunk.
- Add cloud-backed Parquet mode (where practical).
- Reduce full-file rewrite limitations for larger datasets.

**Targets**
- `crates/gall-datalake/src/parquet.rs`
- `crates/gall-datalake/src/partition.rs` (new)

**Acceptance**
- Partitioned writes/reads verified.
- Benchmarks show improvement over monolithic rewrite path on moderate dataset sizes.

### P1.3 Async persistence API strategy

**Scope**
- Define async-compatible trunk surface without breaking existing sync API.
- Preferred approach: introduce `AsyncTrunk` trait + adapter layer.

**Targets**
- `crates/gall/src/trunk.rs`
- Async-capable trunk impls in `gall-cloud` first.

**Acceptance**
- Clear async path for high-latency backends; sync API remains stable.

## P2 (Polish and UX Parity)

### P2.1 Builder default persistence ergonomics

**Scope**
- Evaluate optional "default durable trunk" mode (or explicit profile presets) instead of implicit in-memory default.

**Acceptance**
- Backward compatible migration path and documented behavior.

### P2.2 Canopy graph/discovery observability endpoints

**Scope**
- Add grove topology/graph endpoints and richer real-time observability payloads.

**Targets**
- `crates/gall-canopy/src/handlers.rs`
- `crates/gall-canopy/src/router.rs`

### P2.3 CLI parity expansion

**Scope**
- Add discovery/mesh commands and dynamic trunk catalog/selection UX.

## Execution Order

1. `P0.2` Sync surface parity (dependency for robust grove/discovery behavior)
2. `P0.3` Grove orchestration APIs
3. `P0.1` Nursery/dynamic factories
4. `P0.4` SQL Server trunk
5. `P0.5` Network discovery
6. `P1` and `P2` tracks

## Test Strategy

- Keep `cargo test --workspace` green after each milestone.
- Add milestone-focused integration tests:
  - sync conflict behavior
  - grove multi-tree orchestration
  - dynamic trunk instantiation
  - SQL Server trunk conformance
  - discovery protocol behavior
- Add targeted benches where behavior changes could affect throughput/latency.

## Risks

- Sync semantics changes can introduce regressions in loop prevention and conflict outcomes.
- Dynamic factory config maps can become weakly typed and error-prone without strong validation.
- Discovery features can create noisy behavior if not well-scoped/feature-gated.

## Definition of Done (Parity Phase)

- All `P0` acceptance criteria met.
- Documentation updated for new APIs and feature flags.
- No regressions in existing Gall tests.
