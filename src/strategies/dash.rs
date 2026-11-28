//! `DashMap`: a concurrent hash map that shards its keyspace across internal
//! `RwLock`s.
//!
//! This is the "use a concurrent data structure" answer. Compared with
//! [`crate::strategies::mutex`] it removes the single global lock; compared
//! with [`crate::strategies::atomic`] it pays hashing plus per-shard lock
//! bookkeeping on every event.

use dashmap::DashMap;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

pub fn run(cfg: &Config) -> Run {
    let map: DashMap<usize, u64> = DashMap::with_capacity(cfg.keys);

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            let mut slot = map.entry(k).or_insert(0);
            *slot = (*slot).wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| map.get(&k).map(|v| *v).unwrap_or(0));

    // Materialize in key order so the checksum is independent of shard layout.
    let table = (0..cfg.keys)
        .map(|k| map.get(&k).map(|v| *v).unwrap_or(0))
        .collect();

    Run {
        ingest,
        query,
        table,
        sink,
    }
}
