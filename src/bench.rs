//! A small, dependency-free timing harness.
//!
//! Criterion is excellent for micro-benchmarks, but a thread-count × key-space
//! sweep needs a stable *matrix* of medians plus machine-readable output, so
//! the primary harness is hand-rolled and deliberately simple:
//!
//! * one untimed warm-up run (page-in, allocator warm-up, branch predictors);
//! * `repeats` timed runs;
//! * median (robust to the occasional scheduler hiccup) and minimum (best-case
//!   signal) are both reported;
//! * every run's checksum is asserted identical, so a "fast" strategy that
//!   computes the wrong answer fails loudly instead of winning.

use std::time::Duration;

/// One timed execution, as produced by [`crate::Strategy::run`] plus its
/// checksum.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub ingest: Duration,
    pub query: Duration,
    pub checksum: u64,
    pub sink: u64,
}

/// Summary statistics for one phase.
#[derive(Clone, Copy, Debug)]
pub struct Stat {
    pub min: Duration,
    pub median: Duration,
    pub mean: Duration,
    pub stdev: Duration,
}

impl Stat {
    pub fn from_samples(samples: &[Duration]) -> Self {
        assert!(!samples.is_empty(), "no samples");
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();

        let min = sorted[0];
        let median = sorted[sorted.len() / 2];

        let ns: Vec<f64> = sorted.iter().map(|d| d.as_secs_f64() * 1e9).collect();
        let mean_ns = ns.iter().sum::<f64>() / ns.len() as f64;
        let var_ns = ns
            .iter()
            .map(|x| {
                let d = x - mean_ns;
                d * d
            })
            .sum::<f64>()
            / ns.len() as f64;

        Self {
            min,
            median,
            mean: Duration::from_secs_f64(mean_ns / 1e9),
            stdev: Duration::from_secs_f64(var_ns.sqrt() / 1e9),
        }
    }
}

/// Aggregate result of a measurement run.
#[derive(Clone, Copy, Debug)]
pub struct Summary {
    pub ingest: Stat,
    pub query: Stat,
    pub checksum: u64,
    pub sink: u64,
}

/// Warm up, then take `repeats` timed samples and summarize them.
///
/// Panics if the checksum is not identical across repeats: a nondeterministic
/// result means the workload is broken, and the timing is meaningless.
pub fn measure<F>(warmup: usize, repeats: usize, mut f: F) -> Summary
where
    F: FnMut() -> Sample,
{
    assert!(repeats > 0, "repeats must be > 0");

    for _ in 0..warmup {
        let s = f();
        std::hint::black_box((s.checksum, s.sink));
    }

    let mut samples = Vec::with_capacity(repeats);
    for _ in 0..repeats {
        let s = f();
        std::hint::black_box((s.checksum, s.sink));
        samples.push(s);
    }

    let checksum = samples[0].checksum;
    for s in &samples {
        assert_eq!(
            s.checksum, checksum,
            "checksum changed between repeats: workload is not deterministic"
        );
    }

    let ingest: Vec<Duration> = samples.iter().map(|s| s.ingest).collect();
    let query: Vec<Duration> = samples.iter().map(|s| s.query).collect();

    Summary {
        ingest: Stat::from_samples(&ingest),
        query: Stat::from_samples(&query),
        checksum,
        sink: samples[0].sink,
    }
}
