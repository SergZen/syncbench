//! The correctness contract of the whole benchmark.
//!
//! Timing comparisons are only meaningful if every strategy computes the same
//! answer. This test runs a small workload through all 13 strategies across
//! several key spaces and thread counts and asserts that both the accumulator
//! checksum and the query-phase reduction match the single-threaded baseline
//! exactly.

use syncbench::{work, Config, Strategy};

fn config(keys: usize, threads: usize) -> Config {
    Config {
        events: 5_000,
        keys,
        rounds: 4,
        queries: 2_000,
        threads,
        seed: 0x1234_5678_9ABC_DEF0,
    }
}

#[test]
fn all_strategies_agree() {
    for keys in [1usize, 2, 7, 64, 1024] {
        for threads in [1usize, 2, 3, 5] {
            let cfg = config(keys, threads);
            let reference = Strategy::Baseline.run(&cfg);

            for strategy in Strategy::ALL {
                let run = strategy.run(&cfg);
                assert_eq!(
                    run.table.len(),
                    keys,
                    "{} returned the wrong table size (keys={keys}, threads={threads})",
                    strategy.name()
                );
                assert_eq!(
                    run.checksum(),
                    reference.checksum(),
                    "{} produced a different accumulator (keys={keys}, threads={threads})",
                    strategy.name()
                );
                assert_eq!(
                    run.sink,
                    reference.sink,
                    "{} produced a different query reduction (keys={keys}, threads={threads})",
                    strategy.name()
                );
            }
        }
    }
}

#[test]
fn more_threads_than_events_is_legal() {
    let cfg = Config {
        events: 3,
        keys: 8,
        rounds: 2,
        queries: 4,
        threads: 8,
        seed: 1,
    };
    let expected = work::checksum(&Strategy::Baseline.run(&cfg).table);
    for strategy in Strategy::ALL {
        assert_eq!(
            strategy.run(&cfg).checksum(),
            expected,
            "{}",
            strategy.name()
        );
    }
}

#[test]
fn config_validation_rejects_zero_sizes() {
    let mut cfg = Config::default();
    assert!(cfg.validate().is_ok());

    cfg.keys = 0;
    assert!(cfg.validate().is_err());

    cfg = Config::default();
    cfg.threads = 0;
    assert!(cfg.validate().is_err());

    cfg = Config::default();
    cfg.events = 0;
    assert!(cfg.validate().is_err());
}
