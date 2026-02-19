use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use gall::prelude::*;
use std::time::Instant;
use tempfile::TempDir;

// ~500 byte JSON payload — comparable to AcornDB's TestDocument (512-byte Data field)
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct BenchDoc {
    id: String,
    name: String,
    description: String,
    value: i64,
    is_active: bool,
    padding: String,
}

fn make_docs(n: usize) -> Vec<BenchDoc> {
    let pad = "x".repeat(350);
    (0..n)
        .map(|i| BenchDoc {
            id: format!("doc-{i}"),
            name: format!("Document {i}"),
            description: format!(
                "Description for document {i} with extra text to simulate real data"
            ),
            value: i as i64,
            is_active: i % 10 != 0,
            padding: pad.clone(),
        })
        .collect()
}

/// Deterministic pseudo-random shuffle of IDs (seed 42).
fn shuffled_ids(n: usize, prefix: &str) -> Vec<String> {
    let mut order: Vec<usize> = (0..n).collect();
    let mut rng = 42u64;
    for i in (1..n).rev() {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let j = (rng >> 33) as usize % (i + 1);
        order.swap(i, j);
    }
    order.iter().map(|i| format!("{prefix}{i}")).collect()
}

// ═══════════════════════════════════════════════════════════════════════════════
// Sequential Write — matches AcornDB: BasicOperationsBenchmarks.Stash_*
//                                   + TrunkPerformanceBenchmarks.Sequential_Write_*
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_stash(c: &mut Criterion) {
    let mut group = c.benchmark_group("stash");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);

        group.bench_with_input(BenchmarkId::new("memory", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    let start = Instant::now();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("btree", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(BTreeTrunk::in_memory())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    let start = Instant::now();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("file", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(FileTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    let start = Instant::now();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("docstore", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(DocStoreTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    let start = Instant::now();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    total += start.elapsed();
                }
                total
            });
        });
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Random Read — matches AcornDB: BasicOperationsBenchmarks.Crack_*
//                               + TrunkPerformanceBenchmarks.Random_Read_*
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_crack(c: &mut Criterion) {
    let mut group = c.benchmark_group("crack");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);
        let ids = shuffled_ids(size, "doc-");

        group.bench_with_input(BenchmarkId::new("memory", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("btree", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(BTreeTrunk::in_memory())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("file", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(FileTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("docstore", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(DocStoreTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Cold Read — Cache evicted before reads to measure true trunk read performance.
// This isolates the trunk's read path (deserialize from backing store) without
// the DashMap cache masking the cost.
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_crack_cold(c: &mut Criterion) {
    let mut group = c.benchmark_group("crack_cold");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);
        let ids = shuffled_ids(size, "doc-");

        group.bench_with_input(BenchmarkId::new("memory", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    tree.evict_cache();
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("btree", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(BTreeTrunk::in_memory())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    tree.evict_cache();
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("file", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(FileTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    tree.evict_cache();
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });

        group.bench_with_input(BenchmarkId::new("docstore", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tmp = TempDir::new().unwrap();
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .with_trunk(DocStoreTrunk::new(tmp.path(), "bench").unwrap())
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    tree.evict_cache();
                    let start = Instant::now();
                    for id in &ids {
                        let _ = tree.crack(id);
                    }
                    total += start.elapsed();
                }
                total
            });
        });
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Delete — matches AcornDB: BasicOperationsBenchmarks.Toss_*
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_toss(c: &mut Criterion) {
    let mut group = c.benchmark_group("toss");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);
        let ids: Vec<String> = (0..size).map(|i| format!("doc-{i}")).collect();

        group.bench_with_input(BenchmarkId::new("memory", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let tree = TreeBuilder::<BenchDoc>::new("bench")
                        .in_memory()
                        .ttl_enabled(false)
                        .sprout()
                        .unwrap();
                    for d in &docs {
                        tree.stash(d).unwrap();
                    }
                    let start = Instant::now();
                    for id in &ids {
                        tree.toss(id).unwrap();
                    }
                    total += start.elapsed();
                }
                total
            });
        });
    }

    group.finish();
}

// ═══════════════════════════════════════════════════════════════════════════════
// Mixed Workload (70% read / 30% write) — matches AcornDB:
//   BasicOperationsBenchmarks.StashAndCrack_Mixed
//   TrunkPerformanceBenchmarks.Mixed_70Read_30Write_*
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_mixed_workload(c: &mut Criterion) {
    let mut group = c.benchmark_group("mixed_workload");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);
        let half = size / 2;
        let read_ids: Vec<String> = (0..half).map(|i| format!("doc-{i}")).collect();

        group.bench_with_input(
            BenchmarkId::new("memory_70r_30w", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree = TreeBuilder::<BenchDoc>::new("bench")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout()
                            .unwrap();
                        // Pre-populate half the dataset for reads
                        for d in &docs[..half] {
                            tree.stash(d).unwrap();
                        }
                        let start = Instant::now();
                        let mut write_idx = half;
                        let mut read_idx = 0usize;
                        for i in 0..docs.len() {
                            if i % 10 < 7 {
                                let _ = tree.crack(&read_ids[read_idx % read_ids.len()]);
                                read_idx += 1;
                            } else if write_idx < docs.len() {
                                tree.stash(&docs[write_idx]).unwrap();
                                write_idx += 1;
                            }
                        }
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("btree_70r_30w", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree = TreeBuilder::<BenchDoc>::new("bench")
                            .with_trunk(BTreeTrunk::in_memory())
                            .ttl_enabled(false)
                            .sprout()
                            .unwrap();
                        for d in &docs[..half] {
                            tree.stash(d).unwrap();
                        }
                        let start = Instant::now();
                        let mut write_idx = half;
                        let mut read_idx = 0usize;
                        for i in 0..docs.len() {
                            if i % 10 < 7 {
                                let _ = tree.crack(&read_ids[read_idx % read_ids.len()]);
                                read_idx += 1;
                            } else if write_idx < docs.len() {
                                tree.stash(&docs[write_idx]).unwrap();
                                write_idx += 1;
                            }
                        }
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
// Serialization — measures raw serde_json vs AcornDB's System.Text.Json
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_serialization(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialization");

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let docs = make_docs(size);
        let ser = SerializerKind::Json;
        let bytes: Vec<Vec<u8>> = docs.iter().map(|d| ser.serialize(d).unwrap()).collect();

        group.bench_with_input(
            BenchmarkId::new("serialize_json", size),
            &size,
            |b, _| {
                b.iter(|| {
                    for d in &docs {
                        std::hint::black_box(ser.serialize(d).unwrap());
                    }
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("deserialize_json", size),
            &size,
            |b, _| {
                b.iter(|| {
                    for b in &bytes {
                        std::hint::black_box(ser.deserialize::<BenchDoc>(b).unwrap());
                    }
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_stash,
    bench_crack,
    bench_crack_cold,
    bench_toss,
    bench_mixed_workload,
    bench_serialization,
);
criterion_main!(benches);
