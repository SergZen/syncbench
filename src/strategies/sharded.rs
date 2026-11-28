//! Sharded `Mutex`: the keyspace is partitioned into `S` independent slices,
//! each guarded by its own `std::sync::Mutex`.
//!
//! This is the cheapest way to demonstrate lock granularity. With `S = 1` it is
//! exactly the global mutex; as `S` grows, threads that touch different shards
//! stop contending. It is not lock-free — a hot key still serialises — but the
//! *expected* contention falls roughly as `S`.
//!
//! Shards are chosen as `next_power_of_two(4 * threads)`, capped at the key
//! space size, so a 2-thread run uses 8 shards and an 8-thread run uses 32.

use std::sync::Mutex;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

pub fn run(cfg: &Config) -> Run {
    let shards = cfg
        .threads
        .max(1)
        .saturating_mul(4)
        .next_power_of_two()
        .min(cfg.keys.next_power_of_two())
        .max(1);
    let per = cfg.keys.div_ceil(shards);

    let table: Vec<Mutex<Vec<u64>>> = (0..shards).map(|_| Mutex::new(vec![0u64; per])).collect();

    let locate = |k: usize| {
        let shard = (k / per).min(shards - 1);
        (shard, k - shard * per)
    };

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let (shard, idx) = locate(work::key(raw, cfg.keys));
            let mut guard = table[shard].lock().expect("mutex poisoned");
            guard[idx] = guard[idx].wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| {
        let (shard, idx) = locate(k);
        table[shard].lock().expect("mutex poisoned")[idx]
    });

    let mut snapshot = Vec::with_capacity(cfg.keys);
    for shard in &table {
        let guard = shard.lock().expect("mutex poisoned");
        snapshot.extend_from_slice(&guard);
    }
    snapshot.truncate(cfg.keys);

    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}
