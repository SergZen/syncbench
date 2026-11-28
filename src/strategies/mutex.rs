//! Exclusive-lock strategies: `std::sync::Mutex` and `parking_lot::Mutex`.
//!
//! Both take the lock once per event. That is the *point*: it is the naive but
//! extremely common pattern ("wrap the shared map in a mutex"), and it shows
//! exactly where a global lock stops scaling.

use std::sync::{Arc, Mutex};

use parking_lot::Mutex as PlMutex;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

pub fn std_mutex(cfg: &Config) -> Run {
    let table = Arc::new(Mutex::new(vec![0u64; cfg.keys]));

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            let mut guard = table.lock().expect("mutex poisoned");
            guard[k] = guard[k].wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table.lock().expect("mutex poisoned")[k]);

    let snapshot = table.lock().expect("mutex poisoned").clone();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}

pub fn parking_lot_mutex(cfg: &Config) -> Run {
    let table = Arc::new(PlMutex::new(vec![0u64; cfg.keys]));

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            let mut guard = table.lock();
            guard[k] = guard[k].wrapping_add(w);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table.lock()[k]);

    let snapshot = table.lock().clone();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}
