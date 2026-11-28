//! Reader/writer locks: `std::sync::RwLock` and `parking_lot::RwLock`.
//!
//! Ingest takes the write lock per event, so the ingest phase is expected to be
//! no better than a mutex (and often worse: `RwLock` has more state to update).
//! The interesting half is the query phase, where read locks are shared and the
//! read-mostly workload can actually scale.

use std::sync::{Arc, RwLock};

use parking_lot::RwLock as PlRwLock;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

pub fn std_rwlock(cfg: &Config) -> Run {
    let table = Arc::new(RwLock::new(vec![0u64; cfg.keys]));

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            let mut guard = table.write().expect("rwlock poisoned");
            guard[k] = guard[k].wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table.read().expect("rwlock poisoned")[k]);

    let snapshot = table.read().expect("rwlock poisoned").clone();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}

pub fn parking_lot_rwlock(cfg: &Config) -> Run {
    let table = Arc::new(PlRwLock::new(vec![0u64; cfg.keys]));

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            let mut guard = table.write();
            guard[k] = guard[k].wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table.read()[k]);

    let snapshot = table.read().clone();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}
