# GallDB

An embeddable, reactive object store in Rust — inspired by AcornDB. Pluggable storage backends, two-stage middleware, thin events, and a fluent query engine.

## Features

- **7 storage backends** — Memory, File, BTree, DocStore, Cached, NearFar, Resilient, plus SQLite via `gall-rdbms`
- **Two-stage middleware** — `TypedMiddleware<T>` for policy/validation, `BytesRoot` for compression/encryption
- **Compression** (gzip) and **AEAD encryption** (AES-256-GCM + Argon2id KDF) as feature-gated `BytesRoot` pipelines
- **Indexing** — `ScalarIndex` (with uniqueness enforcement) and `IdentityIndex`, automatic maintenance on stash/toss
- **Fluent query engine** — `QueryBuilder` with `.where_eq()`, `.where_range()`, `.filter()`, `.explain()`; automatic index selection
- **Conflict resolution** — Pluggable `ConflictJudge` trait (Timestamp, Version, LocalWins, RemoteWins)
- **Transactions** — Accumulate stash/toss ops, then commit or rollback atomically
- **Thin reactive events** — Broadcast `TreeChange` via crossbeam-channel (no `T` cloning)
- **Sync protocol** — `Branch<T>` trait, `InProcessBranch`, `HttpBranch` (feature-gated), `Tangle` with delta sync via watermark tracking
- **Grove** — Multi-tree management with type-erased storage and aggregate stats
- **Policy engine** — `PolicyRule<T>` trait for custom validation as typed middleware
- **Builder API** — `TreeBuilder` for fluent tree construction
- **Default profiles** — `DurableLocal` (default: file + LRU) and `Legacy` (memory + no-eviction), with compatibility toggles
- **Metrics** — Per-tree stats, branch stats, grove-level aggregation

## Workspace Crates

| Crate | Description |
|-------|-------------|
| `gall` | Core library — Tree, Trunk, middleware, indexing, query, sync, events |
| `gall-macros` | `#[derive(Nutment)]` proc-macro (auto-detects `id`/`key` fields) |
| `gall-cli` | CLI binary for manual testing (`stash`/`crack`/`toss` JSON payloads) |
| `gall-rdbms` | SQLite trunk (`SqliteTrunk`) via rusqlite |

## Quick Start

```rust
use gall::prelude::*;
use std::sync::Arc;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct User {
    id: String,
    email: String,
}

fn main() -> Result<()> {
    let tree = TreeBuilder::<User>::new("users")
        .sprout()?;

    // Stash
    tree.stash(&User { id: "u1".into(), email: "alice@example.com".into() })?;

    // Crack
    let user = tree.crack("u1")?.unwrap();
    assert_eq!(user.email, "alice@example.com");

    // Index + Query
    let idx = Arc::new(ScalarIndex::new("email", |u: &User| u.email.clone()));
    tree.add_index(idx);

    let results = tree.query()
        .where_eq("email", "alice@example.com".to_string())
        .execute()?;

    // Toss
    tree.toss("u1")?;

    Ok(())
}
```

## Default Profiles

`TreeBuilder::new(...).sprout()` now uses the `DurableLocal` profile by default:

- Trunk: `FileTrunk` in `.gall-data/<collection>` (or `$GALL_DATA_DIR`)
- Cache: `LruStrategy` with default size `10_000`

Legacy behavior remains available:

- Programmatic: `.legacy_defaults()` or `.with_default_profile(DefaultProfile::Legacy)`
- Environment toggle: `GALL_LEGACY_DEFAULTS=1` (or `GALL_DEFAULT_PROFILE=legacy`)

## Feature Flags

| Feature | Dependencies | Description |
|---------|-------------|-------------|
| `compression` | `flate2` | Gzip compression `BytesRoot` |
| `encryption` | `aes-gcm`, `argon2`, `rand` | AES-256-GCM encryption `BytesRoot` |
| `http-sync` | `reqwest` | `HttpBranch` for network sync |

## Build & Test

```bash
cargo test --workspace                   # Run all tests
cargo test -p gall                       # Core library only
cargo test -p gall-rdbms                 # SQLite tests
cargo test -p gall --features http-sync  # Include HTTP branch tests
cargo run -p gall-cli -- --help          # CLI
```

## CLI Sync & Mesh

```bash
# Sync one collection with another collection
cargo run -p gall-cli -- --collection users sync --remote-collection users_remote --mode bidirectional

# Build mesh links
cargo run -p gall-cli -- mesh entangle --source users_a --target users_b
cargo run -p gall-cli -- mesh entangle --source users_b --target users_c

# Inspect and run mesh sync rounds
cargo run -p gall-cli -- mesh list
cargo run -p gall-cli -- mesh sync --rounds 2
```

## License

Dual-licensed under Apache 2.0 or MIT.
