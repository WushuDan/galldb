use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use gall::prelude::*;
use std::sync::Arc;
use std::time::Instant;

// Product model with multiple filterable fields — comparable to AcornDB's Product model
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, DeriveNutment)]
struct Product {
    id: String,
    name: String,
    category: String,
    price: f64,
    stock: i32,
    is_active: bool,
}

fn make_products(n: usize) -> Vec<Product> {
    let categories = ["Electronics", "Clothing", "Books", "Home", "Sports"];
    (0..n)
        .map(|i| Product {
            id: format!("prod-{i}"),
            name: format!("Product {i}"),
            category: categories[i % categories.len()].to_string(),
            price: (i % 1000) as f64 + 0.99,
            stock: (i % 500) as i32,
            is_active: i % 10 != 0,
        })
        .collect()
}

fn populated_tree(n: usize) -> Tree<Product> {
    let tree = TreeBuilder::<Product>::new("products")
        .in_memory()
        .ttl_enabled(false)
        .sprout()
        .unwrap();
    for p in &make_products(n) {
        tree.stash(p).unwrap();
    }
    tree
}

// ═══════════════════════════════════════════════════════════════════════════════
// Full Scan & Filtering — matches AcornDB: QueryPerformanceBenchmarks
//   Query_FullScan_NoFilter, Query_SimpleFilter_*, Query_ComplexFilter_*
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_query_scan(c: &mut Criterion) {
    let mut group = c.benchmark_group("query_scan");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let tree = populated_tree(size);

        // Full scan — no filter (baseline)
        group.bench_with_input(BenchmarkId::new("full_scan", size), &size, |b, _| {
            b.iter_custom(|iters| {
                let mut total = std::time::Duration::ZERO;
                for _ in 0..iters {
                    let start = Instant::now();
                    std::hint::black_box(tree.scan().unwrap().execute().unwrap());
                    total += start.elapsed();
                }
                total
            });
        });

        // Simple filter — category equality
        group.bench_with_input(
            BenchmarkId::new("filter_category", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.category == "Electronics")
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Simple filter — price range
        group.bench_with_input(
            BenchmarkId::new("filter_price_range", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.price >= 100.0 && p.price <= 500.0)
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Simple filter — boolean (is_active)
        group.bench_with_input(
            BenchmarkId::new("filter_is_active", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.is_active)
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Complex filter — multiple conditions
        group.bench_with_input(
            BenchmarkId::new("filter_complex", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| {
                                    p.category == "Electronics"
                                        && p.price < 500.0
                                        && p.is_active
                                        && p.stock > 0
                                })
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // String contains filter (most expensive per AcornDB results)
        group.bench_with_input(
            BenchmarkId::new("filter_string_contains", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.name.contains("Product 1"))
                                .execute()
                                .unwrap(),
                        );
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
// Sorting — matches AcornDB: QueryPerformanceBenchmarks
//   Query_Sort_SingleField_*, Query_Sort_MultipleFields, Query_FilterAndSort
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_query_sort(c: &mut Criterion) {
    let mut group = c.benchmark_group("query_sort");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(size as u64));
        let tree = populated_tree(size);

        // Sort by single field (price ascending)
        group.bench_with_input(
            BenchmarkId::new("sort_price_asc", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .order_by(|a, b| {
                                    a.price
                                        .partial_cmp(&b.price)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Sort by multiple fields (category then price)
        group.bench_with_input(
            BenchmarkId::new("sort_category_price", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .order_by(|a, b| {
                                    a.category.cmp(&b.category).then_with(|| {
                                        a.price
                                            .partial_cmp(&b.price)
                                            .unwrap_or(std::cmp::Ordering::Equal)
                                    })
                                })
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Filter + sort combined
        group.bench_with_input(
            BenchmarkId::new("filter_and_sort", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.is_active && p.stock > 0)
                                .order_by(|a, b| {
                                    a.price
                                        .partial_cmp(&b.price)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                                .execute()
                                .unwrap(),
                        );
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
// Pagination — matches AcornDB: QueryPerformanceBenchmarks
//   Query_Pagination_FirstPage, _MiddlePage, _LastPage
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_query_pagination(c: &mut Criterion) {
    let mut group = c.benchmark_group("query_pagination");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        group.throughput(Throughput::Elements(20)); // page size
        let tree = populated_tree(size);

        // First page (skip 0, take 20)
        group.bench_with_input(
            BenchmarkId::new("first_page", size),
            &size,
            |b, _| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .order_by(|a, b| {
                                    a.price
                                        .partial_cmp(&b.price)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                                .take(20)
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Middle page
        group.bench_with_input(
            BenchmarkId::new("middle_page", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .order_by(|a, b| {
                                    a.price
                                        .partial_cmp(&b.price)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                                .skip(size / 2)
                                .take(20)
                                .execute()
                                .unwrap(),
                        );
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Last page
        group.bench_with_input(
            BenchmarkId::new("last_page", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .order_by(|a, b| {
                                    a.price
                                        .partial_cmp(&b.price)
                                        .unwrap_or(std::cmp::Ordering::Equal)
                                })
                                .skip(size.saturating_sub(20))
                                .take(20)
                                .execute()
                                .unwrap(),
                        );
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
// Index Lookup — matches AcornDB: QueryPerformanceBenchmarks (FluentQuery with index)
// ═══════════════════════════════════════════════════════════════════════════════

fn bench_query_index(c: &mut Criterion) {
    let mut group = c.benchmark_group("query_index");
    group.sample_size(50);

    for size in [1_000usize, 10_000] {
        // Index point lookup — single value
        group.bench_with_input(
            BenchmarkId::new("index_lookup", size),
            &size,
            |b, &size| {
                let tree = TreeBuilder::<Product>::new("products")
                    .in_memory()
                    .ttl_enabled(false)
                    .sprout()
                    .unwrap();
                let idx = Arc::new(ScalarIndex::new("category", |p: &Product| {
                    p.category.clone()
                }));
                tree.add_index(idx.clone());
                for p in &make_products(size) {
                    tree.stash(p).unwrap();
                }
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        let ids = idx.lookup(&"Electronics".to_string());
                        std::hint::black_box(tree.query_ids(&ids).unwrap().execute().unwrap());
                        total += start.elapsed();
                    }
                    total
                });
            },
        );

        // Scan vs index comparison — same query, scan path
        group.bench_with_input(
            BenchmarkId::new("scan_equivalent", size),
            &size,
            |b, &size| {
                let tree = populated_tree(size);
                b.iter_custom(|iters| {
                    let mut total = std::time::Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        std::hint::black_box(
                            tree.scan()
                                .unwrap()
                                .filter(|p| p.category == "Electronics")
                                .execute()
                                .unwrap(),
                        );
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
    bench_query_scan,
    bench_query_sort,
    bench_query_pagination,
    bench_query_index,
);
criterion_main!(benches);
