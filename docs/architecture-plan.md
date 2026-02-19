# Gall — Rust Reimplementation of AcornDB (Updated MECE Plan)

## Context

Gall is a distributed, embeddable, reactive NoSQL object database reimplemented in Rust. The original AcornDB (.NET) relies on generics, LINQ, reflection (auto-ID detection), and System.Reactive.

AcordDB is located at /Users/dan.hurley/dev/projects/acorndb

The Rust version must provide equivalent capabilities using idiomatic Rust patterns and explicit layering where C# used reflection/expression trees.

Key Rust realities addressed in this update:
- Closures are opaque (no expression-tree introspection)
- Trait objects + borrowed returns + mutability can create architectural traps
- broadcast events require Clone; embedding payloads forces expensive clones
- "Byte middleware" and "typed policy/validation" should not be the same layer
- Encryption should be AEAD (auth + encryption), not CBC-only

---

## Workspace Layout (updated naming)

```
gall/
├── Cargo.toml
├── crates/
│   ├── gall/               # Core library
│   ├── gall-macros/        # Derive macros (Nutment, indexes)
│   ├── gall-rdbms/         # SQLite/Postgres/MySQL trunks
│   ├── gall-cloud/         # S3/Azure/Dynamo/AzureTable trunks
│   ├── gall-datalake/      # Parquet/TieredTrunk
│   ├── gall-cli/           # CLI
│   ├── gall-canopy/        # Web dashboard
│   └── gall-bench/         # Criterion benches
└── docs/
```

---

## Work Packages (MECE, Updated)

### 1) Project Scaffolding & Cross-Cutting Concerns

Everything needed before feature work: workspace, errors, logging, serialization, feature flags.

Items:
- Cargo workspace root + [workspace.dependencies]
- gall::Error (thiserror), no anyhow in library
- Structured logging via tracing
- Serializer trait: serialize<T> / deserialize<T> (default serde_json)
- Feature flags: rdbms, cloud, datalake, canopy, git, tokio

Updated decisions:
- Rust edition 2021
- Async is feature-gated and should not "infect" core types unless necessary

---

### 2) Core Data Model (pure data)

All domain types flowing through the system; no behavior.

Types:
- Nut<T>: id, payload, timestamp, expires_at, version
- Nutment trait: fn id(&self) -> &str; (derive macro)
- Leaf<T>, LeafBatch<T>, LeafType
- TreeStats, GroveStats, BranchStats

Updated additions:
- Collection / tree name is explicit, not derived from type_name::<T>() for storage paths (not stable across refactors).
- Add collection: String or tree_kind: String to Tree<T> config and to file layout.

---

### 3) Storage Abstraction (Split into Persistence + Pipelines)

Major change: Your original Trunk<T> mixed persistence + root middleware management. That will cause mutability/object-safety pain.

Updated architecture: 3 distinct layers
1. Trunk = persistence only (bytes-in/bytes-out)
2. Bytes pipeline = transforms raw bytes (compress/encrypt/checksum)
3. Typed middleware = policy/validation hooks over T / Nut<T>

#### 3.1 Trunk (bytes-only)

```rust
pub trait Trunk: Send + Sync {
  fn stash_bytes(&self, collection: &str, id: &str, bytes: &[u8]) -> Result<()>;
  fn crack_bytes(&self, collection: &str, id: &str) -> Result<Option<Vec<u8>>>;
  fn toss(&self, collection: &str, id: &str) -> Result<()>;
  fn crack_all(&self, collection: &str) -> Result<Vec<(String, Vec<u8>)>>;
  fn capabilities(&self) -> TrunkCapabilities;
}
```

TrunkCapabilities remains similar (history/sync/durability/async/native indexes/etc).

#### 3.2 BytesRoot (byte middleware pipeline)

```rust
pub trait BytesRoot: Send + Sync {
  fn name(&self) -> &str;
  fn sequence(&self) -> i32;
  fn signature(&self) -> String;
  fn on_stash(&self, bytes: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>>;
  fn on_crack(&self, bytes: Vec<u8>, ctx: &mut RootCtx) -> Result<Vec<u8>>;
}
```

RootPipeline is owned by Tree (or by a TreeConfig), not by the trunk.

#### 3.3 TypedMiddleware (typed policy/validation layer)

Policy shouldn't be a byte-root (because it needs to inspect fields).

```rust
pub trait TypedMiddleware<T>: Send + Sync {
  fn name(&self) -> &str;
  fn before_stash(&self, id: &str, item: &T, nut: &Nut<T>) -> Result<()>;
  fn after_crack(&self, id: &str, nut: &Nut<T>) -> Result<()>;
}
```

---

### 4) Built-in Storage Backends (Trunks)

Each backend implements bytes-only Trunk. Type handling stays in Tree<T> via serializer.

- MemoryTrunk — concurrent map storing bytes
- FileTrunk — {base}/{collection}/{id}.json or {id}.bin (bytes), deterministic naming
- BTreeTrunk — sled or custom B-tree/mmap target
- GitTrunk — git2, stash = commit; history via log
- CachedTrunk — wrapper that caches bytes (write-through)
- NearFarTrunk — two-tier (near+far), bytes-level
- DocumentStoreTrunk — single-file store of bytes (or JSON)

Updated note: Backends should not know about roots/middleware. They store bytes.

---

### 5) Cache System & TTL Enforcement

Cache can be typed (Nut<T>) or bytes cache (Vec<u8>). For simplicity and performance:
- Cache typed Nut<T> inside Tree<T> after deserialization.
- Optional bytes cache at trunk wrapper layers.

Items:
- CacheStrategy (LRU, none)
- TTL cleanup task (std thread or tokio feature)
- APIs: cleanup_expired(), get_expiring(within)

Updated recommendation: TTL should remove from cache and call toss on trunk; emit a Toss event.

---

### 6) Indexing System (Updated to typed indexes)

Indexes are per-tree typed: Index<T>.

```rust
pub trait Index<T>: Send + Sync {
  fn name(&self) -> &str;
  fn add(&self, id: &str, doc: &T);
  fn remove(&self, id: &str, doc: &T);
  fn clear(&self);
  fn stats(&self) -> IndexStatistics;
}
```

Specializations:
- ScalarIndex<T, P: Ord>
- CompositeIndex<T, K: Ord> (use a real key type, not Vec<Box<dyn Any>>)
- TextIndex<T>
- TimeSeriesIndex<T>
- IdentityIndex (often just the cache map keys)

Index registration:
- Keep closure extractors: extractor: Arc<dyn Fn(&T) -> P + Send + Sync>
- Optional macro ergonomics: #[gall::index(field="email")]

---

### 7) Query Engine (Two-lane API, explicit scan vs index-aware)

Because closures are opaque, you already planned predicate structs. This update makes it harder to "accidentally assume" indexes.

Two lanes:
1. Scan query (ergonomic, closure-based, always full scan)
2. Planned query (predicate-struct-based, index-aware)

```rust
tree.query_scan()
  .filter(|u: &User| u.age >= 18)
  .order_by(|u| u.name.clone());

tree.query()
  .where_eq("email", "alice@example.com")
  .use_index("idx_email");
```

Planner supports:
- FullScan
- IndexSeek
- IndexRangeScan
- IndexScan
- IndexMerge (optional)

explain() returns the chosen plan.

---

### 8) Conflict Resolution (unchanged)

Keep ConflictJudge<T> and outcomes (KeepLocal, KeepRemote, Merged).

Updated note: Ensure merging doesn't require cloning giant payloads: consider Arc<T> internally if payloads are large.

---

### 9) Tree (Core Engine) — Updated composition

Tree composes:
- bytes-only trunk
- bytes pipeline
- typed middleware
- serializer
- cache + indexes + conflict judge

```rust
pub struct Tree<T> {
  tree_id: String,
  collection: String,
  trunk: Arc<dyn Trunk>,
  serializer: Arc<dyn Serializer>,
  bytes_pipeline: RootPipeline,
  typed_middleware: Vec<Box<dyn TypedMiddleware<T>>>,
  cache: DashMap<String, Nut<T>>,
  // indexes, branches, tangles, stats...
}
```

Updated API philosophy — stash runs:
1. build Nut<T>
2. typed middleware before_stash
3. serialize -> bytes roots on_stash
4. trunk stash_bytes
5. update cache + indexes
6. emit thin event

---

### 10) Transactions (Clarified semantics)

Updated plan:
- MVP transactions guarantee atomicity in the Tree layer for simple trunks:
  - MemoryTrunk, FileTrunk (best-effort durability)
- Add an extension trait later for trunks that can apply an atomic batch.

Two-tier:
1. TreeTransaction MVP: accumulate ops, apply, rollback in-memory
2. Optional: TransactionalTrunk for real atomic commit on durable stores

---

### 11) Reactive Events & Subscriptions (Thin events)

Broadcast + payload forces clones. Keep events thin.

```rust
pub struct TreeChange {
  pub change_type: ChangeType,
  pub id: String,
  pub timestamp: DateTime<Utc>,
  pub version: u32,
}
```

Consumers that need the document call crack(id).

(Optionally: "rich events" behind a feature flag using Arc<T> payloads.)

---

### 12) Sync Protocol & Networking (Trait async strategy clarified)

Branch + HTTP sync + in-process sync + tangles.

Updated async guidance:
- If you want async in traits: use async_trait behind a feature flag, or explicit boxed futures.
- Keep an in-process branch first (simpler, deterministic, easier tests).

Components:
- HttpBranch (feature-gated tokio/reqwest)
- InProcessBranch
- Tangle loop prevention via visited_trees
- MeshCoordinator

---

### 13) Grove (Multi-Tree Management)

Same concept: multi-tree container with type erasure.

Updated note: Storing Box<dyn Any> is fine, but the ergonomics improve if you store Arc<dyn Any + Send + Sync> and return Arc<Tree<T>> on downcast.

---

### 14) Security (Encryption) — AEAD only

Updated plan:
- AEAD: aes-gcm or chacha20poly1305
- Password-based key derivation: prefer argon2id (or PBKDF2 with modern iteration counts if you must)
- Encryption is a BytesRoot at sequence ~200
- Compression (if used) must run before encryption

---

### 15) Compression (BytesRoot)

gzip/brotli/no-op as a bytes root (sequence ~100).

---

### 16) Policy Engine (Typed middleware, not bytes root)

Belongs in TypedMiddleware<T> (before serialize / after deserialize), not in the bytes pipeline.
- PolicyRule, PolicyEngine unchanged
- PolicyContext includes tree_id, collection, operation type, tags, timestamps, etc.
- PolicyEnforcementMiddleware<T> implements TypedMiddleware<T>

---

### 17) Metrics & Observability

Same idea: collector, histograms, exports.

Updated note — Observe pipeline overhead separately:
- serialize time, bytes roots time, trunk time, deserialize time, index update time

---

### 18) Builder API & Factory Registry

Same concepts:
- fluent builder (Acorn<T> renamed or keep as Gall flavor)
- trunk factory registry ("Nursery")

Updated note: Builder should require/allow explicit collection name to avoid type-name stability issues.

---

### 19) RDBMS Persistence (gall-rdbms)

- SqliteTrunk (rusqlite)
- PostgresTrunk (sqlx or tokio-postgres)
- MySqlTrunk (sqlx)

Updated note: RDBMS trunks store bytes + metadata; indexes can be native where supported, but Gall's core index layer remains in-memory unless explicitly extended.

---

### 20) Cloud Persistence (gall-cloud)

Same components (S3, Azure Blob, DynamoDB, Azure Table).

Updated note:
- Design cloud trunks around batching + concurrency limits (configurable), because costs and rate limits matter.
- If you do local caching, do it as a trunk wrapper.

---

### 21) DataLake Persistence (gall-datalake)

- ParquetTrunk (arrow-rs)
- TieredTrunk hot/cold tier with background migration

---

### 22) CLI (gall-cli)

Same command set.

Updated note: Ensure CLI operations refer to collection name explicitly (or show available collections from storage).

---

### 23) Web Dashboard (gall-canopy)

Same axum + websocket concept.

Updated note: Websocket stream should publish thin events and let the UI request document details as needed.

---

### 24) Testing & Benchmarking (continuous)

Same categories: unit, integration, benchmarks, property tests, CI.

Updated additions:
- Property tests for bytes pipeline round-trips (compress+encrypt combos)
- Determinism tests for event ordering and sync loop prevention

---

## Updated "Known Gaps vs C#"

- LINQ expression analysis → predicate structs + explicit index lane
- Reflection auto-ID → derive macro
- Rx operators → broadcast + optional stream adapters, but thin events
- SignalR → websockets
- SQL Server trunk → still optional / later

---

## Implementation Order (dependency-aware, MVP-first)

```
1 → 2 → 3 (split trunk/pipelines) → 4
→ 9 (Tree core) → 11 (thin events) → 5 (cache/TTL)
→ 6 (typed indexes) → 7 (two-lane query)
→ 8 (conflict) → 10 (MVP transactions semantics)
→ 12 (InProcessBranch/Tangle first, HTTP later) → 13 (Grove)
→ 15 (compression) → 14 (AEAD encryption) → 16 (typed policy)
→ 17 (metrics) → 18 (builder)
→ 19/20/21 (persistence expansions)
→ 22 (CLI) → 23 (Canopy)
→ 24 (tests/benches throughout)
```

---

## Three Non-Negotiables (to avoid rewrites)

1. Trunk is persistence-only bytes API; pipelines are separate components
2. Thin events (no T in broadcast)
3. AEAD encryption (and compress-before-encrypt)
