//! Single-threaded reference points.
//!
//! `plain` is the true lower bound: no synchronization, no interior mutability,
//! one thread. `refcell` adds `RefCell`'s runtime borrow flag per event, which
//! is the cheapest possible "I still have to check access" primitive and
//! isolates the cost of dynamic borrow checking from the cost of atomics/locks.

use std::cell::RefCell;
use std::time::{Duration, Instant};

use crate::work;
use crate::{Config, Run};

pub fn plain(cfg: &Config) -> Run {
    let mut table = vec![0u64; cfg.keys];
    let start = Instant::now();
    for i in 0..cfg.events {
        let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
        let k = work::key(raw, cfg.keys);
        table[k] = table[k].wrapping_add(w);
    }
    let ingest = start.elapsed();

    let (query, sink) = query_single(cfg, &table);
    Run {
        ingest,
        query,
        table,
        sink,
    }
}

pub fn refcell(cfg: &Config) -> Run {
    let table = RefCell::new(vec![0u64; cfg.keys]);
    let start = Instant::now();
    for i in 0..cfg.events {
        let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
        let k = work::key(raw, cfg.keys);
        let mut guard = table.borrow_mut();
        guard[k] = guard[k].wrapping_add(w);
    }
    let ingest = start.elapsed();

    let table = table.into_inner();
    let (query, sink) = query_single(cfg, &table);
    Run {
        ingest,
        query,
        table,
        sink,
    }
}

fn query_single(cfg: &Config, table: &[u64]) -> (Duration, u64) {
    let start = Instant::now();
    let mut acc = 0u64;
    for q in 0..cfg.queries {
        let k = work::query_key(q as u64, cfg.seed, cfg.keys);
        acc = acc.wrapping_add(table[k]);
    }
    (start.elapsed(), acc)
}
