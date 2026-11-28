//! The strategy catalogue and the shared parallel scaffolding.
//!
//! Every strategy implements the same two-phase contract:
//!
//! 1. **ingest** — read-modify-write a shared accumulator, one update per event;
//! 2. **query** — read-only lookups over the final accumulator.
//!
//! The scaffolding ([`run_chunked`]) splits `total` items into contiguous
//! chunks, spawns `threads` scoped workers, releases them together through a
//! barrier, and measures wall time until every worker has been joined. Using
//! contiguous chunks (rather than a work-stealing pool) keeps the amount of
//! work per thread identical for every strategy and avoids pulling `rayon`'s
//! scheduler into the comparison.

pub mod atomic;
pub mod baseline;
pub mod channel;
pub mod dash;
pub mod mutex;
pub mod rwlock;
pub mod sharded;
pub mod spin;

use std::ops::Range;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use crate::work;
use crate::{Config, Run};

/// Every synchronization strategy under test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Strategy {
    /// Plain single-threaded `Vec<u64>`, no synchronization at all.
    Baseline,
    /// Single-threaded `RefCell<Vec<u64>>` (interior mutability, no atomics).
    BaselineRefCell,
    /// `std::sync::Mutex<Vec<u64>>`, one lock per event.
    Mutex,
    /// `parking_lot::Mutex<Vec<u64>>`, one lock per event.
    ParkingLotMutex,
    /// `std::sync::RwLock<Vec<u64>>`, one write lock per event, read locks in query.
    RwLock,
    /// `parking_lot::RwLock<Vec<u64>>`.
    ParkingLotRwLock,
    /// `Vec<AtomicU64>` with `Relaxed` `fetch_add` / `load`.
    Atomic,
    /// `Vec<AtomicU64>` where each counter owns a 64-byte cache line.
    AtomicPadded,
    /// `DashMap<usize, u64>` (sharded `RwLock` internally).
    DashMap,
    /// `Vec<Mutex<Vec<u64>>>`: the key space is split across shards.
    ShardedMutex,
    /// Hand-rolled `AtomicBool` spinlock with bounded spinning + yield.
    SpinMutex,
    /// Per-thread local tables shipped to one collector over `crossbeam_channel`.
    ChannelPartial,
    /// Per-thread local tables merged once at the end (no shared writes).
    LocalPartial,
}

impl Strategy {
    pub const ALL: [Strategy; 13] = [
        Strategy::Baseline,
        Strategy::BaselineRefCell,
        Strategy::Mutex,
        Strategy::ParkingLotMutex,
        Strategy::RwLock,
        Strategy::ParkingLotRwLock,
        Strategy::Atomic,
        Strategy::AtomicPadded,
        Strategy::DashMap,
        Strategy::ShardedMutex,
        Strategy::SpinMutex,
        Strategy::ChannelPartial,
        Strategy::LocalPartial,
    ];

    /// Human-readable name used in tables.
    pub fn name(self) -> &'static str {
        match self {
            Strategy::Baseline => "baseline (Vec)",
            Strategy::BaselineRefCell => "baseline (RefCell)",
            Strategy::Mutex => "std::Mutex",
            Strategy::ParkingLotMutex => "parking_lot::Mutex",
            Strategy::RwLock => "std::RwLock",
            Strategy::ParkingLotRwLock => "parking_lot::RwLock",
            Strategy::Atomic => "AtomicU64 (packed)",
            Strategy::AtomicPadded => "AtomicU64 (padded)",
            Strategy::DashMap => "DashMap",
            Strategy::ShardedMutex => "sharded Mutex",
            Strategy::SpinMutex => "spinlock",
            Strategy::ChannelPartial => "channel (collector)",
            Strategy::LocalPartial => "local + merge",
        }
    }

    /// Stable identifier used in CSV output and file names.
    pub fn slug(self) -> &'static str {
        match self {
            Strategy::Baseline => "baseline",
            Strategy::BaselineRefCell => "baseline-refcell",
            Strategy::Mutex => "mutex",
            Strategy::ParkingLotMutex => "pl-mutex",
            Strategy::RwLock => "rwlock",
            Strategy::ParkingLotRwLock => "pl-rwlock",
            Strategy::Atomic => "atomic",
            Strategy::AtomicPadded => "atomic-padded",
            Strategy::DashMap => "dashmap",
            Strategy::ShardedMutex => "sharded-mutex",
            Strategy::SpinMutex => "spin-mutex",
            Strategy::ChannelPartial => "channel-partial",
            Strategy::LocalPartial => "local-partial",
        }
    }

    /// True for strategies that never take a lock in the query phase.
    pub fn lock_free_reads(self) -> bool {
        matches!(
            self,
            Strategy::Baseline
                | Strategy::BaselineRefCell
                | Strategy::Atomic
                | Strategy::AtomicPadded
                | Strategy::ChannelPartial
                | Strategy::LocalPartial
        )
    }

    pub fn run(self, cfg: &Config) -> Run {
        match self {
            Strategy::Baseline => baseline::plain(cfg),
            Strategy::BaselineRefCell => baseline::refcell(cfg),
            Strategy::Mutex => mutex::std_mutex(cfg),
            Strategy::ParkingLotMutex => mutex::parking_lot_mutex(cfg),
            Strategy::RwLock => rwlock::std_rwlock(cfg),
            Strategy::ParkingLotRwLock => rwlock::parking_lot_rwlock(cfg),
            Strategy::Atomic => atomic::packed(cfg),
            Strategy::AtomicPadded => atomic::padded(cfg),
            Strategy::DashMap => dash::run(cfg),
            Strategy::ShardedMutex => sharded::run(cfg),
            Strategy::SpinMutex => spin::run(cfg),
            Strategy::ChannelPartial => channel::collector(cfg),
            Strategy::LocalPartial => channel::local_merge(cfg),
        }
    }
}

impl std::fmt::Display for Strategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// Split `total` items into `parts` contiguous, near-equal chunks.
///
/// The first `total % parts` chunks receive one extra item, so the union is
/// exactly `0..total` with no gaps and no overlap.
pub(crate) fn chunk(total: usize, parts: usize, idx: usize) -> Range<usize> {
    debug_assert!(parts > 0 && idx < parts);
    let base = total / parts;
    let rem = total % parts;
    let lo = idx * base + idx.min(rem);
    let hi = lo + base + usize::from(idx < rem);
    lo..hi
}

/// Run `body` on `threads` workers over contiguous chunks of `total` items.
///
/// Returns `(elapsed, per_thread_results)`. The measured window includes
/// spawning, the start barrier, the work, and joining. Spawn cost is therefore
/// part of the number, which is the honest thing to report: a strategy that
/// needs more threads to win is paying for them.
pub(crate) fn run_chunked<T, F>(threads: usize, total: usize, body: F) -> (Duration, Vec<T>)
where
    T: Send,
    F: Fn(usize, Range<usize>) -> T + Sync,
{
    debug_assert!(threads > 0);
    let barrier = Barrier::new(threads + 1);
    let mut out = Vec::with_capacity(threads);
    let start = Instant::now();

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = &barrier;
            let body = &body;
            let range = chunk(total, threads, tid);
            handles.push(scope.spawn(move || {
                // Align every worker on the same start line so that thread
                // creation skew is not attributed to the strategy.
                barrier.wait();
                body(tid, range)
            }));
        }
        barrier.wait();
        for handle in handles {
            out.push(handle.join().expect("worker thread panicked"));
        }
    });

    (start.elapsed(), out)
}

/// Read-only query phase: `read` is called once per lookup, in parallel.
///
/// The per-thread partial sums are reduced after the timed window so that the
/// reduction itself does not favour strategies with fewer threads.
pub(crate) fn query_phase<F>(cfg: &Config, read: F) -> (Duration, u64)
where
    F: Fn(usize) -> u64 + Sync,
{
    let (elapsed, partials) = run_chunked(cfg.threads, cfg.queries, |_, range| {
        let mut acc = 0u64;
        for q in range {
            let k = work::query_key(q as u64, cfg.seed, cfg.keys);
            acc = acc.wrapping_add(read(k));
        }
        acc
    });
    let sink = partials.into_iter().fold(0u64, u64::wrapping_add);
    (elapsed, sink)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_partition_exactly() {
        for total in 0..100usize {
            for parts in 1..12usize {
                let mut seen = Vec::new();
                for i in 0..parts {
                    seen.extend(chunk(total, parts, i));
                }
                assert_eq!(seen, (0..total).collect::<Vec<_>>());
            }
        }
    }
}
