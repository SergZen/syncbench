//! Message-passing and thread-local strategies.
//!
//! Both avoid shared mutable state during ingest:
//!
//! * `collector` — workers batch updates and ship them over a bounded
//!   `crossbeam_channel` to a single collector thread that owns the table. This
//!   is the classic "log shipping" topology. It is correct and simple, but the
//!   reduction is serialised on one thread, so it cannot scale with cores.
//! * `local_merge` — every worker owns a full private table and the tables are
//!   merged once at the end. No shared writes at all, so ingest is perfectly
//!   parallel; the price is `threads * keys * 8` bytes of memory and an
//!   `O(threads * keys)` merge.
//!
//! The query phase reads the materialised table without any synchronization.
//! That is sound because the table is immutable by then, and it is the correct
//! engineering answer: if data never changes, it needs no lock.

use std::time::Instant;

use crossbeam_channel::bounded;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

/// Updates per channel message. Small enough to overlap with the collector,
/// large enough that per-message overhead does not dominate.
const BATCH: usize = 4096;
/// Bounded queue depth: backpressure instead of unbounded memory growth.
const QUEUE: usize = 64;

pub fn collector(cfg: &Config) -> Run {
    let (tx, rx) = bounded::<Vec<(u32, u64)>>(QUEUE);
    let keys = cfg.keys;

    let collector = std::thread::spawn(move || {
        let mut table = vec![0u64; keys];
        for batch in rx {
            for (k, w) in batch {
                let k = k as usize;
                table[k] = table[k].wrapping_add(w);
            }
        }
        table
    });

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        let mut batch: Vec<(u32, u64)> = Vec::with_capacity(BATCH);
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            batch.push((k as u32, w));
            if batch.len() == BATCH {
                let full = std::mem::replace(&mut batch, Vec::with_capacity(BATCH));
                tx.send(full).expect("collector disappeared");
            }
        }
        if !batch.is_empty() {
            tx.send(batch).expect("collector disappeared");
        }
    });

    // Dropping the last sender closes the channel and lets the collector finish.
    drop(tx);
    let drain_start = Instant::now();
    let table = collector.join().expect("collector panicked");
    let ingest = ingest + drain_start.elapsed();

    let (query, sink) = query_phase(cfg, |k| table[k]);
    Run {
        ingest,
        query,
        table,
        sink,
    }
}

pub fn local_merge(cfg: &Config) -> Run {
    let (ingest, locals) = run_chunked(cfg.threads, cfg.events, |_, range| {
        let mut local = vec![0u64; cfg.keys];
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            local[k] = local[k].wrapping_add(w);
        }
        local
    });

    let merge_start = Instant::now();
    let mut table = vec![0u64; cfg.keys];
    for local in &locals {
        for (acc, v) in table.iter_mut().zip(local) {
            *acc = acc.wrapping_add(*v);
        }
    }
    let ingest = ingest + merge_start.elapsed();

    let (query, sink) = query_phase(cfg, |k| table[k]);
    Run {
        ingest,
        query,
        table,
        sink,
    }
}
