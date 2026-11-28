//! Atomic accumulators.
//!
//! Two layouts, same operation (`fetch_add` with `Relaxed`):
//!
//! * `packed` — one `AtomicU64` per key, contiguous. Adjacent keys share cache
//!   lines, so concurrent updates to neighbouring keys ping-pong the line
//!   between cores. This is false sharing, and it is measured, not assumed.
//! * `padded` — each counter is 64-byte aligned, so every key owns its line.
//!
//! `Relaxed` is sufficient here: the accumulator is a pure reduction, there is
//! no other memory that the ordering could publish or consume. The only
//! synchronisation needed is the atomicity of the read-modify-write itself,
//! which `fetch_add` provides at every ordering.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

/// A single counter occupying its own cache line.
#[repr(align(64))]
#[derive(Debug)]
pub struct Padded(pub AtomicU64);

impl Padded {
    fn zero() -> Self {
        Self(AtomicU64::new(0))
    }
}

pub fn packed(cfg: &Config) -> Run {
    let table: Arc<Vec<AtomicU64>> = Arc::new((0..cfg.keys).map(|_| AtomicU64::new(0)).collect());

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            table[k].fetch_add(w, Ordering::Relaxed);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table[k].load(Ordering::Relaxed));

    let snapshot = table.iter().map(|a| a.load(Ordering::Relaxed)).collect();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}

pub fn padded(cfg: &Config) -> Run {
    let table: Arc<Vec<Padded>> = Arc::new((0..cfg.keys).map(|_| Padded::zero()).collect());

    let (ingest, _) = run_chunked(cfg.threads, cfg.events, |_, range| {
        for i in range {
            let (raw, w) = work::event(i as u64, cfg.seed, cfg.rounds);
            let k = work::key(raw, cfg.keys);
            table[k].0.fetch_add(w, Ordering::Relaxed);
        }
    });

    let (query, sink) = query_phase(cfg, |k| table[k].0.load(Ordering::Relaxed));

    let snapshot = table.iter().map(|p| p.0.load(Ordering::Relaxed)).collect();
    Run {
        ingest,
        query,
        table: snapshot,
        sink,
    }
}
