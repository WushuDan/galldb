# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Test Commands

```bash
cargo test --workspace                             # Run all tests
cargo test -p gall                                 # Run only core library tests (default features)
cargo test -p gall --features compression          # Include gzip tests
cargo test -p gall --features brotli-compression   # Include brotli tests
cargo test -p gall --features encryption           # Include AES-GCM tests
cargo test -p gall --features compression,encryption # Include pipeline combo tests
cargo test -p gall --features brotli-compression,encryption # Include brotli+encryption tests
cargo test -p gall --features git                  # Include GitTrunk tests
cargo test -p gall --features discovery            # Include discovery tests
cargo test -p gall --features async                # Include AsyncTrunk tests
cargo bench -p gall-bench -- --test                # Verify benchmarks compile and run
cargo run -p gall-cli -- --help                    # Run CLI
cargo check --workspace                            # Type-check without building
cargo check -p gall-rdbms --features postgres      # Type-check PostgreSQL trunk
cargo check -p gall-rdbms --features mysql         # Type-check MySQL trunk
cargo check -p gall-rdbms --features mssql         # Type-check SQL Server trunk
cargo check -p gall-cli --features discovery       # Type-check CLI with discovery
cargo check -p gall-canopy --features discovery    # Type-check canopy with discovery
cargo test -p gall-canopy --features discovery     # Include canopy discovery tests
cargo test -p gall-cloud --features cloud-core     # Include CloudTrunk tests
cargo test -p gall-datalake --features parquet     # Include datalake helper tests
cargo run -p gall --example basic_usage            # Run basic usage example
cargo run -p gall --example sync_example           # Run sync example
cargo run -p gall --example query_example          # Run query example
cargo run -p gall --example encrypted_store --features compression,encryption  # Run encrypted store example
```

## Project Overview

GallDB is an embeddable, reactive object store in Rust (inspired by AcornDB). It's a Cargo workspace with eight crates under `crates/`:

- **gall** — Core library. The main API surface.
- **gall-macros** — Proc-macro crate providing `#[derive(Nutment)]` (auto-detects `id` or `key` fields).
- **gall-cli** — CLI binary (`stash`/`crack`/`toss`/`list`/`inspect`/`history`/`stats`/`collections`/`export`/`import`/`migrate`/`cleanup`/`catalog`/`catalog-info`/`catalog-validate`). Supports `--backend nursery --trunk-id <id> --trunk-config key=value` for dynamic trunk creation. Discovery `discover` command supports broadcast mode via `--endpoint`.
- **gall-rdbms** — SQLite, PostgreSQL, MySQL, SQL Server trunks (feature-gated `sqlite`, `postgres`, `mysql`, `mssql`). Native SQL indexes via `SqliteNativeIndex`.
- **gall-cloud** — S3, DynamoDB, Azure Blob, Azure Table trunks (each feature-gated). Generic `CloudTrunk` backed by `CloudStorageProvider` trait (feature: `cloud-core`).
- **gall-datalake** — Parquet trunk and TieredTrunk (feature-gated `parquet`, `tiered`). Datalake helpers: `export_to_parquet`, `import_from_parquet`, `sync_to_datalake` (feature: `parquet`).
- **gall-canopy** — Web dashboard REST API (axum). Topology endpoints (`/api/topology`, `/api/topology/links`) via `with_grove()`. Discovery endpoints (`/api/discovery/peers`, `/api/discovery/peers/{collection}`) via `with_discovery()` (feature: `discovery`). Standalone `MetricsServer` for `/metrics`, `/metrics/json`, `/health`.
- **gall-bench** — Criterion benchmarks.

Dual-licensed Apache-2.0 OR MIT. Minimum Rust version: 1.75. `#![forbid(unsafe_code)]` in the core crate.

## Architecture

### Data Model

- **`Nut<T>`** — Versioned envelope wrapping user data: `id`, `payload: T`, `timestamp`, optional `expires_at`, `version`.
- **`Nutment` trait** — Requires `fn id(&self) -> &str`. Derived via `#[derive(Nutment)]` which looks for an `id` or `key` field.

### Storage Flow: Tree → Middleware → Trunk

**`Tree<T>`** is the primary API. It combines an in-memory cache (`DashMap`), a storage backend, a serializer, and a middleware pipeline. Operations use domain-specific naming:

| Operation | Meaning |
|-----------|---------|
| `stash`   | Store/put |
| `crack`   | Retrieve/get |
| `toss`    | Delete |

**Write path (`stash`):** typed middleware `before_stash` → serialize → bytes roots `on_stash` (in sequence order) → trunk `stash_bytes` → cache insert → publish event.

**Read path (`crack`):** check cache → trunk `crack_bytes` → bytes roots `on_crack` (reverse sequence order) → deserialize → typed middleware `after_crack` → cache insert.

### Two-Stage Middleware (`RootPipeline<T>`)

1. **`TypedMiddleware<T>`** — Operates on deserialized `T`. For policy/validation. Hooks: `before_stash`, `after_crack`.
2. **`BytesRoot`** — Operates on raw bytes. For compression/encryption/checksum. Hooks: `on_stash`, `on_crack`. Ordered by `sequence()` value; applied in reverse on crack.

### Storage Backends (`Trunk` trait)

- **`MemoryTrunk`** — In-memory `DashMap<String, Vec<u8>>`. Non-durable.
- **`FileTrunk`** — Filesystem-based under `{base_dir}/{collection}/`. Uses atomic writes (write to `.tmp`, then rename). Path-unsafe chars in IDs are replaced with `_`.
- **`BTreeTrunk`** — `BTreeMap`-backed, in-memory or persistent (JSON file).
- **`DocStoreTrunk`** — Append-only document store with compaction. Supports history.
- **`CachedTrunk`** — In-memory cache wrapping any inner trunk. Delegates history.
- **`NearFarTrunk`** — Two-tier: reads promote from far to near.
- **`ResilientTrunk`** — Retry wrapper for unreliable backends.
- **`GitTrunk`** — Git-backed with full version history (feature: `git`).
- **`SqliteTrunk`** — SQLite-backed (in `gall-rdbms`, feature: `sqlite`).
- **`MsSqlTrunk`** — SQL Server-backed via tiberius + bb8 (in `gall-rdbms`, feature: `mssql`).
- **Cloud trunks** — S3, DynamoDB, Azure Blob, Azure Table (in `gall-cloud`, each feature-gated).
- **`ParquetTrunk`** — Parquet columnar storage (in `gall-datalake`, feature: `parquet`).
- **`PartitionedParquetTrunk`** — Partitioned Parquet storage distributing data across multiple files by partition strategy (in `gall-datalake`, feature: `parquet`).
- **`TieredTrunk`** — Hot/cold tiering with migration (in `gall-datalake`, feature: `tiered`).

All backends scope data by a `collection` name set in `TreeConfig`.

### Events

`Tree` broadcasts `TreeChange` events (change type, id, timestamp, version) to subscribers via `crossbeam-channel`. Events are metadata-only — no `T` cloning. Dead subscribers are cleaned up on send failure.

### Serializer

The `Serializer` trait has generic methods (`serialize<T>`, `deserialize<T>`), which makes it **not object-safe**. Resolved via `SerializerKind` enum dispatch (currently only `Json`).

### Additional Systems

- **Indexing** — `ScalarIndex` (with optional uniqueness), `IdentityIndex`, `CompositeIndex`, `ComputedIndex`, `TextIndex` (TF-IDF search), `TimeSeriesIndex` (bucketed time ranges). `IndexType` enum reports kind; `IndexState` enum tracks readiness. Indexes update before trunk persistence so unique violations abort early.
- **Query Engine** — `ScanQuery` (full scan with filter/order/skip/take/count/distinct_by/sum/avg/min_by/max_by), `QueryBuilder` (index-aware with `where_eq`/`where_range`/`where_gt`/`where_lt`/`where_gte`/`where_lte`/`where_between`/`where_contains` plus count/distinct_by/sum/avg/min_by/max_by aggregation), cost-based `DefaultQueryPlanner` with selectivity estimation, `explain()` for query plans with candidates list.
- **Conflict Resolution** — `ConflictJudge` trait with `TimestampJudge`, `VersionJudge`, `LocalWinsJudge`, `RemoteWinsJudge`.
- **Transactions** — `TreeTransaction` accumulates stash/toss ops, then `commit()` applies atomically.
- **Sync Protocol** — `Branch` trait, `InProcessBranch`, `HttpBranch` (feature: `http-sync`), `Tangle` (bidirectional sync with delta watermarks, `SyncMode::PullOnly`/`PushOnly`/`Bidirectional`), `Leaf` hop-based loop prevention. `MeshCoordinator` for multi-tree topologies (FullMesh/Ring/Star). `AuditBranch` for operation logging, `MetricsBranch` for sync stats.
- **Grove** — Multi-tree manager with type erasure via `Any` downcasting.
- **Compression** — `CompressionRoot` (BytesRoot, sequence 100) with `GzipProvider` (feature: `compression`), `BrotliProvider` (feature: `brotli-compression`), and `NoCompression`.
- **Encryption** — `EncryptionRoot` (BytesRoot, sequence 200) with `AesGcmProvider` (feature: `encryption`). Supports key-based and password-based (argon2id KDF).
- **Policy Engine** — `PolicyEngine<T>` as `TypedMiddleware<T>` with `TagAccessRule` and `MaxTtlRule`.
- **Metrics** — `OperationTiming`, `StageTimer`, `BranchStatsAtomic`, `GroveStats`, `MetricsCollector` (centralized, with `to_prometheus()` and `to_json()` export).
- **Builder API** — `TreeBuilder<T>` fluent API with `in_memory()`, `with_trunk()`, `with_boxed_trunk()`, `durable()`, `with_file()`, `with_btree()`, `with_docstore()`, `with_lru_cache()`, `with_metrics_collector()`, `with_cache_write_strategy()`, `ttl_enabled()`, `sprout()`. Extension traits: `RdbmsBuilderExt` (with_sqlite/postgres/mysql/mssql), `CloudBuilderExt` (with_s3/dynamodb/azure_blob/azure_table), `DatalakeBuilderExt` (with_parquet/partitioned_parquet).
- **Cache** — LRU eviction strategy with configurable capacity. TTL cleanup via `cleanup_expired_nuts()`. Background TTL automation via `start_ttl_cleanup()` returning `TtlCleanupHandle`.
- **Import/Export** — `ChangeSet`/`ChangeRecord` types; `Tree::export()` and `Tree::import()` for portable data transfer between backends.
- **Canopy** — REST API for managing collections via `Doc { id, json: Value }` (avoids Grove's `Any` downcasting). Includes `/metrics` (Prometheus), `/metrics/json`, and `/health` endpoints. `MetricsServer` provides standalone metrics serving without the full dashboard.
- **Squabble Journal** — `SquabbleJournal` records conflict resolutions with serialized local/remote `Nut<T>` bytes. `Tree::undo_squabble(id)` restores the losing version. Capped ring-buffer with configurable max records. Wired via `TreeBuilder::with_squabble_journal()`.
- **Cloud Abstraction** — `CloudStorageProvider` trait (object-safe via `Pin<Box<dyn Future>>`) with `CloudTrunk` generic implementation. Feature: `cloud-core` in gall-cloud. Existing cloud trunks (S3, DynamoDB, Azure) remain for backward compat.
- **Tracing** — Lightweight `tracing` instrumentation (debug/info/warn) in tree operations, conflict resolution, middleware pipeline, and sync. Zero-cost without a subscriber.
- **Event Operators** — `BufferedSubscription` (batching), `ThrottledSubscription` (rate-limiting), `SampledSubscription` (1-in-N sampling).
- **Partition Strategies** — `PartitionStrategy` trait with `HashPartition` (djb2 hash across N buckets), `PrefixPartition` (first N chars of ID), `DatePartition` (date substring extraction), `ValuePartition` (custom closure), `CompositePartition` (chains multiple strategies). Used by `PartitionedParquetTrunk`.
- **Discovery** — UDP broadcast-based LAN peer discovery (feature: `discovery`). `DiscoveryConfig` builder, `DiscoveryRegistry` thread-safe peer store, `start_discovery()` (broadcast + listen) and `start_discovery_listener()` (listen-only). `DiscoveryHandle` follows `TtlCleanupHandle` pattern. `AutoConnectMonitor` tracks peer changes via `poll_new_peers()`/`poll_lost_peers()`. `AutoEntangleHandle` via `start_auto_entangle()` polls for new/lost peers and invokes type-erased callbacks.
- **Async Persistence** — `AsyncTrunk` trait (object-safe via `Pin<Box<dyn Future>>`, feature: `async`). `AsyncTrunkAdapter` wraps AsyncTrunk→Trunk via `BlockingRuntime`; `SyncTrunkAdapter` wraps Trunk→AsyncTrunk via `spawn_blocking`. Centralized `BlockingRuntime` (tokio current_thread).
- **Auto-Sync** — `start_auto_sync()` spawns a background thread that periodically calls `tangle.sync()`. `AutoSyncConfig` controls interval, error cap, and pause duration. `AutoSyncHandle` follows `TtlCleanupHandle` pattern.
- **Pipeline Observability** — `RootSignature` describes a BytesRoot's identity/config. `PipelineStageMetrics` and `PipelineMetrics` record per-root timing/sizing. `RootPipeline::process_stash_instrumented()`/`process_crack_instrumented()` wrap each root with measurement. `MetricsCollector::record_pipeline_metrics()` accepts results.
- **Policy Root** — `PolicyRoot` is a `BytesRoot` at sequence 50 that validates (no transform) byte payloads via closures. `PolicyRoot::max_size()` rejects oversized payloads. `RedactionRule<T>` trait + `PolicyEngine::evaluate_and_redact()` for field-level redaction. `ViolationLog` capped ring-buffer for violation tracking.
- **Git Remote Operations** — `GitProvider` trait with `DefaultGitProvider` (git2 remote ops). `GitRemoteConfig` (remote_name, auto_push). `GitTrunk::with_remote()`/`with_provider()`/`push()`/`pull()`. Auto-push after stash/toss when configured.

## Architecture Background

This is a Rust reimplementation of AcornDB (.NET). The full plan is in `docs/architecture-plan.md`. Key differences from C#: closures are opaque (no expression-tree introspection), trait objects have object-safety constraints, and broadcast events must be thin (no `T` cloning).

### Three Non-Negotiables

1. **Trunk is persistence-only bytes API**; pipelines are separate components
2. **Thin events** (no `T` in broadcast) — consumers call `crack(id)` if they need the document
3. **AEAD encryption** (compress-before-encrypt ordering)

### Work Packages (all complete)

| WP | Feature |
|----|---------|
| 1  | Scaffolding, errors, logging, serialization |
| 2  | Core data model (Nut, Nutment, Leaf, stats types) |
| 3  | Storage split (Trunk + BytesPipeline + TypedMiddleware) |
| 4  | Built-in backends (Memory, File, BTree, Git, Cached, NearFar) |
| 5  | Cache system & TTL enforcement |
| 6  | Typed indexing system (ScalarIndex, IdentityIndex) |
| 7  | Two-lane query engine (scan + index-aware QueryBuilder) |
| 8  | Conflict resolution (ConflictJudge) |
| 9  | Tree core engine composition |
| 10 | MVP transactions (accumulate + apply/rollback) |
| 11 | Thin reactive events & subscriptions |
| 12 | Sync protocol (InProcessBranch, HttpBranch, Tangle) |
| 13 | Grove (multi-tree management with type erasure) |
| 14 | AEAD encryption (AES-256-GCM, argon2id KDF) |
| 15 | Compression BytesRoot (gzip, sequence 100) |
| 16 | Policy engine (TagAccessRule, MaxTtlRule) |
| 17 | Metrics & observability (per-stage timing) |
| 18 | Builder API (TreeBuilder fluent API) |
| 19 | RDBMS persistence (SQLite) |
| 20 | Cloud persistence (S3, DynamoDB, Azure Blob, Azure Table) |
| 21 | Datalake persistence (Parquet, TieredTrunk) |
| 22 | CLI enhancements |
| 23 | Web dashboard (gall-canopy) |
| 24 | Testing & benchmarking (proptest, Criterion) |
| 25 | Advanced index types (Composite, Computed, Text/TF-IDF, TimeSeries) |
| 26 | Cost-based query planner + extended operators (gt/lt/gte/lte/between/contains) |
| 27 | Centralized MetricsCollector + Prometheus/JSON export |
| 28 | Sync topology (MeshCoordinator, AuditBranch, MetricsBranch, event operators) |
| 29 | RDBMS expansion (PostgreSQL, MySQL, SqliteNativeIndex, SQL Server) |
| 30 | Trunk import/export (ChangeSet/ChangeRecord) |
| 31 | TTL automation (background cleanup thread, stash_with_ttl) |
| 32 | CLI operations expansion (export, import, migrate, cleanup) |
| P1.2 | Partitioned Parquet (PartitionedParquetTrunk, HashPartition, PrefixPartition) |
| P1.3 | Async persistence API (AsyncTrunk trait, AsyncTrunkAdapter, SyncTrunkAdapter, BlockingRuntime) |
| P2.1 | Builder default-persistence ergonomics (durable, with_file, with_btree, with_docstore) |
| P2.2 | Canopy graph/discovery observability (topology endpoints, discovery endpoints, Grove.tree_stats_map) |
| P2.3 | CLI parity expansion (catalog-info, catalog-validate, nursery backend, discover broadcast, with_boxed_trunk) |
| G-A | HTTP sync server (bark routes in canopy) + Hardwood ergonomic server builder |
| G-B | Circuit breaker on ResilientTrunk (Closed/Open/HalfOpen state machine) |
| G-C | Delta export & sync watermarks (export_changes_since, export_since, mark_export_completed) |
| G-D | Discovery auto-connect (AutoConnectMonitor, PeerEvent, poll_new_peers/poll_lost_peers) |
| G-E | Policy engine depth (PolicyContext roles, PolicyAction, PolicyDecision, PolicyViolation) |
| G-F | Metrics latency percentiles (LatencyHistogram, P50/P95/P99 in Prometheus/JSON export) |
| G-G | Caching enhancements (CachedTrunkConfig max_capacity/TTL/warm, CacheWriteStrategy) |
| G-H | Partition strategies (DatePartition, ValuePartition, CompositePartition) |
| G-I | Query engine enhancements (count, distinct_by, sum, avg, min_by, max_by on ScanQuery + QueryBuilder) |
| G-J | Nut provenance fields (origin_node_id, hop_count populated during sync) |
| G-K | Indexing enhancements (ScalarIndex min/max, CaseInsensitiveScalarIndex) |
| G-L | Builder extension traits (RdbmsBuilderExt, CloudBuilderExt, DatalakeBuilderExt) |
| G-M | Branch batch configuration (BatchConfig max_size/flush_timeout on Tangle) |
| W4-17 | Tracing instrumentation (debug/info/warn in tree, tangle, conflict, middleware) |
| W4-8 | UndoSquabble (SquabbleJournal, undo_squabble, squabble_history) |
| W4-18 | Standalone MetricsServer (gall-canopy, Prometheus/JSON/health endpoints) |
| W4-20 | Cloud abstraction (CloudStorageProvider trait, CloudTrunk, cloud-core feature) |
| W4-21 | Datalake helpers (export_to_parquet, import_from_parquet, sync_to_datalake) |
| W4-22 | Examples (basic_usage, sync_example, query_example, encrypted_store) |
| WP-G1 | Tangle auto-sync (AutoSyncConfig, AutoSyncHandle, start_auto_sync background polling) |
| WP-G2 | GitTrunk remote operations (GitProvider trait, DefaultGitProvider, GitRemoteConfig, push/pull/auto_push) |
| WP-G3 | Discovery auto-entangle (AutoEntangleHandle, start_auto_entangle with PeerConnectFn/PeerDisconnectFn callbacks) |
| WP-G4 | Policy enforcement depth (RedactionRule, PolicyRoot BytesRoot at seq 50, ViolationLog capped ring-buffer) |
| WP-G5 | Pipeline observability (RootSignature on BytesRoot, PipelineStageMetrics, instrumented pipeline methods) |
| WP-G6 | CLI init command (gall init \<path\> --collections --init-backend, GroveManifest) |

## Key Conventions

- All public types are re-exported through `gall::prelude`. Non-prelude types (e.g. `StageTimer`, `BranchStatsAtomic`) are accessed via `gall::metrics::*`.
- Integration tests live in `crates/gall/tests/foundations.rs` and `property_tests.rs`. Test types derive `DeriveNutment` from the prelude.
- `TreeConfig` requires a non-empty `collection` name with no path separators.
- Concurrency primitives: `DashMap` for caches, `parking_lot::RwLock` for subscriber lists, `AtomicU64`/`AtomicBool` for stats/flags.
- `#![forbid(unsafe_code)]` in all library crates (gall, gall-rdbms, gall-cloud, gall-datalake, gall-canopy, gall-bench).
- `anyhow` only in binaries; `thiserror` in the library.
- Async is feature-gated — core types stay sync by default. Cloud trunks use `BlockingRuntime` (tokio current_thread) to bridge async SDKs.
- Collection names are explicit (not derived from `type_name::<T>()`).
- Feature gates: `compression` (flate2/gzip), `brotli-compression` (brotli), `encryption` (aes-gcm/argon2/rand), `git` (git2), `http-sync` (reqwest), `discovery` (stdlib UDP), `async` (tokio — AsyncTrunk + adapters). RDBMS: `sqlite`, `postgres`, `mysql`, `mssql` (in gall-rdbms). Cloud: `cloud-core` (generic CloudTrunk), `s3`, `dynamodb`, `azure-blob`, `azure-table` (in gall-cloud). Datalake: `parquet`, `tiered` (in gall-datalake).
