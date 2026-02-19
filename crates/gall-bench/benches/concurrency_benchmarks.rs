use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use gall::prelude::*;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct BenchItem {
    id: String,
    name: String,
    value: i64,
}

const OPS_PER_THREAD: usize = 1_000;

// ═══════════════════════════════════════════════════════════════════════════════
// Concurrent Writes — matches AcornDB: ConcurrencyBenchmarks
//   Concurrent_Writes_MemoryTrunk (each thread writes unique IDs)
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_concurrent_writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_writes");
    group.sample_size(50);

    for num_threads in [1usize, 2, 4, 8] {
        let total_ops = num_threads * OPS_PER_THREAD;
        group.throughput(Throughput::Elements(total_ops as u64));

        // Pre-generate items per thread (unique IDs)
        let items_per_thread: Vec<Vec<BenchItem>> = (0..num_threads)
            .map(|t| {
                (0..OPS_PER_THREAD)
                    .map(|i| BenchItem {
                        id: format!("t{t}-{i}"),
                        name: format!("Thread {t} Item {i}"),
                        value: (t * OPS_PER_THREAD + i) as i64,
                    })
                    .collect()
            })
            .collect();

        group.bench_with_input(
            BenchmarkId::new("memory", num_threads),
            &num_threads,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree = TreeBuilder::<BenchItem>::new("bench")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        let start = Instant::now();
                        std::thread::scope(|s| {
                            for chunk in &items_per_thread {
                                let tree = Arc::clone(&tree);
                                s.spawn(move || {
                                    for item in chunk {
                                        tree.stash(item).unwrap();
                                    }
                                });
                            }
                        });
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
// Concurrent Reads (High Contention) — matches AcornDB:
//   Concurrent_Reads_MemoryTrunk_HighContention
//   (all threads read from same pool of pre-populated items)
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_concurrent_reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_reads");
    group.sample_size(50);

    for num_threads in [1usize, 2, 4, 8] {
        let total_ops = num_threads * OPS_PER_THREAD;
        group.throughput(Throughput::Elements(total_ops as u64));

        // Pre-generate read IDs per thread (deterministic, overlapping)
        let ids_per_thread: Vec<Vec<String>> = (0..num_threads)
            .map(|t| {
                let mut rng = (t as u64 + 1) * 7919;
                (0..OPS_PER_THREAD)
                    .map(|_| {
                        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let idx = (rng >> 33) as usize % 1000;
                        format!("item-{idx}")
                    })
                    .collect()
            })
            .collect();

        group.bench_with_input(
            BenchmarkId::new("memory", num_threads),
            &num_threads,
            |b, _| {
                // Pre-populate tree once — reads don't mutate
                let tree = TreeBuilder::<BenchItem>::new("bench")
                    .in_memory()
                    .ttl_enabled(false)
                    .sprout_arc()
                    .unwrap();
                for i in 0..1000 {
                    tree.stash(&BenchItem {
                        id: format!("item-{i}"),
                        name: format!("Item {i}"),
                        value: i as i64,
                    })
                    .unwrap();
                }
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::thread::scope(|s| {
                            for chunk in &ids_per_thread {
                                let tree = Arc::clone(&tree);
                                s.spawn(move || {
                                    for id in chunk {
                                        let _ = tree.crack(id);
                                    }
                                });
                            }
                        });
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
// Concurrent Mixed (70% Read / 30% Write) — matches AcornDB:
//   Concurrent_Mixed_70Read_30Write_MemoryTrunk
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_concurrent_mixed(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_mixed");
    group.sample_size(50);

    for num_threads in [1usize, 2, 4, 8] {
        let total_ops = num_threads * OPS_PER_THREAD;
        group.throughput(Throughput::Elements(total_ops as u64));

        // Pre-generate read IDs and write items per thread
        let read_ids_per_thread: Vec<Vec<String>> = (0..num_threads)
            .map(|t| {
                let mut rng = (t as u64 + 1) * 7919;
                let num_reads = OPS_PER_THREAD * 7 / 10;
                (0..num_reads)
                    .map(|_| {
                        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let idx = (rng >> 33) as usize % 1000;
                        format!("item-{idx}")
                    })
                    .collect()
            })
            .collect();
        let write_items_per_thread: Vec<Vec<BenchItem>> = (0..num_threads)
            .map(|t| {
                let num_writes = OPS_PER_THREAD * 3 / 10;
                (0..num_writes)
                    .map(|i| BenchItem {
                        id: format!("new-t{t}-{i}"),
                        name: format!("New Thread {t} Item {i}"),
                        value: (t * 10000 + i) as i64,
                    })
                    .collect()
            })
            .collect();

        group.bench_with_input(
            BenchmarkId::new("memory_70r_30w", num_threads),
            &num_threads,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree = TreeBuilder::<BenchItem>::new("bench")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        // Pre-populate 1000 items for reads
                        for i in 0..1000 {
                            tree.stash(&BenchItem {
                                id: format!("item-{i}"),
                                name: format!("Item {i}"),
                                value: i as i64,
                            })
                            .unwrap();
                        }
                        let start = Instant::now();
                        std::thread::scope(|s| {
                            for t in 0..read_ids_per_thread.len() {
                                let tree = Arc::clone(&tree);
                                let reads = &read_ids_per_thread[t];
                                let writes = &write_items_per_thread[t];
                                s.spawn(move || {
                                    let mut read_idx = 0;
                                    let mut write_idx = 0;
                                    for i in 0..OPS_PER_THREAD {
                                        if i % 10 < 7 && read_idx < reads.len() {
                                            let _ = tree.crack(&reads[read_idx]);
                                            read_idx += 1;
                                        } else if write_idx < writes.len() {
                                            tree.stash(&writes[write_idx]).unwrap();
                                            write_idx += 1;
                                        }
                                    }
                                });
                            }
                        });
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
// Lock Contention — matches AcornDB:
//   Lock_Contention_Hotspot_Updates (all threads update same document)
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_lock_contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("lock_contention");
    group.sample_size(50);

    for num_threads in [1usize, 2, 4, 8] {
        let total_ops = num_threads * OPS_PER_THREAD;
        group.throughput(Throughput::Elements(total_ops as u64));

        // Pre-generate updates per thread
        let updates_per_thread: Vec<Vec<BenchItem>> = (0..num_threads)
            .map(|t| {
                (0..OPS_PER_THREAD)
                    .map(|i| BenchItem {
                        id: "hot-doc".to_string(),
                        name: format!("Updated by thread {t}"),
                        value: (t * OPS_PER_THREAD + i) as i64,
                    })
                    .collect()
            })
            .collect();

        group.bench_with_input(
            BenchmarkId::new("hotspot_updates", num_threads),
            &num_threads,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let tree = TreeBuilder::<BenchItem>::new("bench")
                            .in_memory()
                            .ttl_enabled(false)
                            .sprout_arc()
                            .unwrap();
                        tree.stash(&BenchItem {
                            id: "hot-doc".to_string(),
                            name: "Hot Document".to_string(),
                            value: 0,
                        })
                        .unwrap();
                        let start = Instant::now();
                        std::thread::scope(|s| {
                            for chunk in &updates_per_thread {
                                let tree = Arc::clone(&tree);
                                s.spawn(move || {
                                    for item in chunk {
                                        tree.stash(item).unwrap();
                                    }
                                });
                            }
                        });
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
    bench_concurrent_writes,
    bench_concurrent_reads,
    bench_concurrent_mixed,
    bench_lock_contention,
);
criterion_main!(benches);
