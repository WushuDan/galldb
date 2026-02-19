use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use gall::prelude::*;
use std::time::Instant;

// Small item to focus on sync overhead rather than serialization
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct SyncItem {
    id: String,
    name: String,
    value: i64,
}

fn make_sync_items(n: usize, prefix: &str) -> Vec<SyncItem> {
    (0..n)
        .map(|i| SyncItem {
            id: format!("{prefix}{i}"),
            name: format!("Item {i}"),
            value: i as i64,
        })
        .collect()
}

// ═══════════════════════════════════════════════════════════════════════════════
// Push Sync — matches AcornDB: SyncBenchmarks.InProcessSync_Push
// Source has N items, target is empty. Push from source to target.
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_sync_push(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_push");
    group.sample_size(30);

    for size in [100usize, 1_000] {
        group.throughput(Throughput::Elements(size as u64));
        let items = make_sync_items(size, "item-");

        group.bench_with_input(BenchmarkId::new("push", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let source = TreeBuilder::<SyncItem>::new("source")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout_arc()
                        .unwrap();
                    let target = TreeBuilder::<SyncItem>::new("target")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout_arc()
                        .unwrap();
                    for item in &items {
                        source.stash(item).unwrap();
                    }
                    source
                        .entangle_with(
                            target.clone(),
                            TangleConfig {
                                mode: SyncMode::PushOnly,
                                conflict_strategy: ConflictStrategy::Overwrite,
                                batch_config: None,
                                journal: None,
                            },
                        )
                        .unwrap();
                    let start = Instant::now();
                    source.shake().unwrap();
                    total += start.elapsed();
                }
                total
            });
        });
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Bidirectional Sync — matches AcornDB: SyncBenchmarks.InProcessSync_Bidirectional
// Each side has N/2 unique items. Sync merges both directions.
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_sync_bidirectional(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_bidirectional");
    group.sample_size(20);

    for size in [100usize, 1_000] {
        group.throughput(Throughput::Elements(size as u64));
        let half = size / 2;
        let items_a = make_sync_items(half, "a-");
        let items_b = make_sync_items(half, "b-");

        group.bench_with_input(
            BenchmarkId::new("bidirectional", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree_a = TreeBuilder::<SyncItem>::new("tree_a")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        let tree_b = TreeBuilder::<SyncItem>::new("tree_b")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        for item in &items_a {
                            tree_a.stash(item).unwrap();
                        }
                        for item in &items_b {
                            tree_b.stash(item).unwrap();
                        }
                        tree_a
                            .entangle_with(
                                tree_b.clone(),
                                TangleConfig {
                                    mode: SyncMode::Bidirectional,
                                    conflict_strategy: ConflictStrategy::Overwrite,
                                    batch_config: None,
                                    journal: None,
                                },
                            )
                            .unwrap();
                        tree_b
                            .entangle_with(
                                tree_a.clone(),
                                TangleConfig {
                                    mode: SyncMode::Bidirectional,
                                    conflict_strategy: ConflictStrategy::Overwrite,
                                    batch_config: None,
                                    journal: None,
                                },
                            )
                            .unwrap();
                        let start = Instant::now();
                        tree_a.shake().unwrap();
                        tree_b.shake().unwrap();
                        total += start.elapsed();
                    }
                    total
                });
            },
        );
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Conflict Resolution — matches AcornDB: ConflictResolutionBenchmarks
//   Squabble_LocalWins, Squabble_IncomingWins
// Both trees have the same IDs with different values. Sync triggers conflicts.
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_sync_conflict(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_conflict");
    group.sample_size(30);

    for size in [100usize, 1_000] {
        group.throughput(Throughput::Elements(size as u64));

        // LocalWins — cheapest: no writes needed on conflict
        group.bench_with_input(
            BenchmarkId::new("local_wins", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let source = TreeBuilder::<SyncItem>::new("source")
                            .in_memory()
                            .ttl_enabled(false)
                            .with_conflict_judge(LocalWinsJudge)
                            .sprout_arc()
                            .unwrap();
                        let target = TreeBuilder::<SyncItem>::new("target")
                            .in_memory()
                            .ttl_enabled(false)
                            .with_conflict_judge(LocalWinsJudge)
                            .sprout_arc()
                            .unwrap();
                        for i in 0..size {
                            source
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Source item {i}"),
                                    value: i as i64,
                                })
                                .unwrap();
                        }
                        for i in 0..size {
                            target
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Target item {i}"),
                                    value: (i as i64) + 1000,
                                })
                                .unwrap();
                        }
                        target
                            .entangle_with(
                                source.clone(),
                                TangleConfig {
                                    mode: SyncMode::PullOnly,
                                    conflict_strategy: ConflictStrategy::UseJudge,
                                    batch_config: None,
                                    journal: None,
                                },
                            )
                            .unwrap();
                        let start = Instant::now();
                        target.shake().unwrap();
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // RemoteWins — most expensive: writes for every conflict
        group.bench_with_input(
            BenchmarkId::new("remote_wins", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let source = TreeBuilder::<SyncItem>::new("source")
                            .in_memory()
                            .ttl_enabled(false)
                            .with_conflict_judge(RemoteWinsJudge)
                            .sprout_arc()
                            .unwrap();
                        let target = TreeBuilder::<SyncItem>::new("target")
                            .in_memory()
                            .ttl_enabled(false)
                            .with_conflict_judge(RemoteWinsJudge)
                            .sprout_arc()
                            .unwrap();
                        for i in 0..size {
                            source
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Source item {i}"),
                                    value: i as i64,
                                })
                                .unwrap();
                        }
                        for i in 0..size {
                            target
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Target item {i}"),
                                    value: (i as i64) + 1000,
                                })
                                .unwrap();
                        }
                        target
                            .entangle_with(
                                source.clone(),
                                TangleConfig {
                                    mode: SyncMode::PullOnly,
                                    conflict_strategy: ConflictStrategy::UseJudge,
                                    batch_config: None,
                                    journal: None,
                                },
                            )
                            .unwrap();
                        let start = Instant::now();
                        target.shake().unwrap();
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // TimestampJudge — last-write-wins (default)
        group.bench_with_input(
            BenchmarkId::new("timestamp", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let source = TreeBuilder::<SyncItem>::new("source")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        let target = TreeBuilder::<SyncItem>::new("target")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        for i in 0..size {
                            source
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Source item {i}"),
                                    value: i as i64,
                                })
                                .unwrap();
                        }
                        for i in 0..size {
                            target
                                .stash(&SyncItem {
                                    id: format!("item-{i}"),
                                    name: format!("Target item {i}"),
                                    value: (i as i64) + 1000,
                                })
                                .unwrap();
                        }
                        target
                            .entangle_with(
                                source.clone(),
                                TangleConfig {
                                    mode: SyncMode::PullOnly,
                                    conflict_strategy: ConflictStrategy::UseJudge,
                                    batch_config: None,
                                    journal: None,
                                },
                            )
                            .unwrap();
                        let start = Instant::now();
                        target.shake().unwrap();
                        total += start.elapsed();
                    }
                    total
                });
            },
        );
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Export Changes — matches AcornDB: SyncBenchmarks.ExportChanges_Performance
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_export(c: &mut Criterion) {
    let mut group = c.benchmark_group("export");
    group.sample_size(50);

    for size in [100usize, 1_000] {
        group.throughput(Throughput::Elements(size as u64));
        let items = make_sync_items(size, "item-");

        group.bench_with_input(
            BenchmarkId::new("export_changes", size),
            &size,
            |b, _| {
                let tree = TreeBuilder::<SyncItem>::new("bench")
                    .in_memory()
                    .ttl_enabled(false)
                    .sprout()
                    .unwrap();
                for item in &items {
                    tree.stash(item).unwrap();
                }
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(tree.export().unwrap());
                        total += start.elapsed();
                    }
                    total
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_sync_push,
    bench_sync_bidirectional,
    bench_sync_conflict,
    bench_export,
);
criterion_main!(benches);
