//! # syncbench
//!
//! An apples-to-apples benchmark of Rust synchronization primitives under one
//! fixed, deterministic workload: a write-dominated keyed aggregation followed
//! by a read-dominated query pass.
//!
//! The invariant that makes the comparison meaningful: for a given [`Config`],
//! **every** [`Strategy`] performs exactly the same per-event arithmetic and
//! must produce the same accumulator table. The harness verifies that with
//! [`work::checksum`]; a mismatch is a bug, not a timing difference.
//!
//! See `docs/METHODOLOGY.md` for the experimental design.

#![deny(unsafe_code)]
#![warn(missing_debug_implementations)]

use std::time::Duration;

pub mod bench;
pub mod strategies;
pub mod work;

pub use strategies::Strategy;

/// Everything that defines the workload. `events`, `keys`, `rounds` and
/// `queries` are held constant across strategies; only `threads` varies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// Total events to aggregate. Split into contiguous chunks, one per thread.
    pub events: usize,
    /// Size of the key space (number of accumulator slots).
    pub keys: usize,
    /// Arithmetic rounds per event (the "heavy" part of the calculation).
    pub rounds: u32,
    /// Total lookups in the read-only query phase.
    pub queries: usize,
    /// Worker threads. `1` is the in-harness single-thread reference.
    pub threads: usize,
    /// Workload seed; changes the key/weight stream, never the cost.
    pub seed: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            events: 1_000_000,
            keys: 4096,
            rounds: 8,
            queries: 1_000_000,
            threads: 2,
            seed: 0xDEAD_BEEF_CAFE_F00D,
        }
    }
}

impl Config {
    /// Reject configurations that would make the comparison ill-defined.
    pub fn validate(&self) -> Result<(), String> {
        if self.keys == 0 {
            return Err("keys must be > 0".into());
        }
        if self.threads == 0 {
            return Err("threads must be > 0".into());
        }
        if self.events == 0 {
            return Err("events must be > 0".into());
        }
        if self.keys > u32::MAX as usize {
            return Err("keys must fit in u32 (channel strategy encodes keys as u32)".into());
        }
        Ok(())
    }
}

/// One execution of a strategy.
///
/// Timings cover the parallel region including thread spawn/join and the
/// start barrier, but exclude the final checksum (which is computed by the
/// caller, outside the measured window).
#[derive(Clone, Debug)]
pub struct Run {
    /// Ingest phase: read-modify-write of the shared accumulator.
    pub ingest: Duration,
    /// Query phase: read-only lookups over the final accumulator.
    pub query: Duration,
    /// Final accumulator, one slot per key, fully materialized.
    pub table: Vec<u64>,
    /// Query-phase reduction. Black-boxed by the harness to defeat DCE.
    pub sink: u64,
}

impl Run {
    pub fn checksum(&self) -> u64 {
        work::checksum(&self.table)
    }
}
