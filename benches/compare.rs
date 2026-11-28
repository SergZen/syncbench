//! Criterion regression bench for the headline configurations.
//!
//! This is deliberately *not* the primary harness. Criterion answers "did this
//! get slower since the last commit?" very well; the sweep binary answers
//! "how does each primitive scale across thread counts and key spaces?".
//! Keep both: criterion for regression tracking, the sweep for the full matrix.
//!
//! Run with:
//! ```text
//! cargo bench --bench compare
//! ```

use std::hint::black_box;
use std::time::Duration;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use syncbench::{Config, Strategy};

const EVENTS: usize = 200_000;
const KEYS: usize = 4096;
const ROUNDS: u32 = 8;

fn config(threads: usize) -> Config {
    Config {
        events: EVENTS,
        keys: KEYS,
        rounds: ROUNDS,
        queries: EVENTS,
        threads,
        seed: 0xDEAD_BEEF_CAFE_F00D,
    }
}

fn bench_threads(c: &mut Criterion, threads: usize) {
    let cfg = config(threads);
    let mut group = c.benchmark_group(format!("full_run_{threads}t"));
    group.throughput(Throughput::Elements(EVENTS as u64));
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(2));
    group.sample_size(10);

    for strategy in Strategy::ALL {
        group.bench_function(BenchmarkId::from_parameter(strategy.slug()), |b| {
            b.iter(|| {
                let run = strategy.run(&cfg);
                let checksum = run.checksum();
                black_box(run.sink);
                black_box(checksum)
            })
        });
    }

    group.finish();
}

fn ingest_and_query(c: &mut Criterion) {
    bench_threads(c, 1);
    bench_threads(c, 2);
}

criterion_group!(benches, ingest_and_query);
criterion_main!(benches);
