//! A hand-rolled test-and-test-and-set spinlock over `AtomicBool`.
//!
//! This is the "exotic primitive" baseline that shows why the OS scheduler is
//! usually better than spinning: on a machine with fewer runnable CPUs than
//! threads, a spinner burns the timeslice of the thread that actually holds the
//! lock. Real spinlocks therefore spin briefly and then yield; so does this one
//! (64 `spin_loop` hints, then `yield_now`), which prevents livelock while
//! keeping the spin cost visible.
//!
//! The lock itself is the only `unsafe` in the crate, and it is confined to
//! this module: `UnsafeCell` is required to hand out `&mut T` through a shared
//! reference. The guard's `Drop` releases with `Release`, acquisition uses
//! `Acquire`, so the critical section is correctly synchronised.
#![allow(unsafe_code)]

use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::strategies::{query_phase, run_chunked};
use crate::work;
use crate::{Config, Run};

#[derive(Debug)]
pub struct SpinLock<T> {
    flag: AtomicBool,
    data: UnsafeCell<T>,
}

// SAFETY: access to `data` is only possible through a `SpinGuard`, and only one
// guard can exist at a time because it requires winning the `flag` CAS.
unsafe impl<T: Send> Sync for SpinLock<T> {}
unsafe impl<T: Send> Send for SpinLock<T> {}

impl<T> SpinLock<T> {
    pub fn new(data: T) -> Self {
        Self {
            flag: AtomicBool::new(false),
            data: UnsafeCell::new(data),
        }
    }

    pub fn lock(&self) -> SpinGuard<'_, T> {
        let mut spins = 0u32;
        loop {
            if self
                .flag
                .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return SpinGuard { lock: self };
            }
            // Test-and-test-and-set: spin on a plain load until the lock looks
            // free, so we do not hammer the cache line with failed CASes.
            while self.flag.load(Ordering::Relaxed) {
                if spins < 64 {
                    spin_loop();
                    spins += 1;
                } else {
                    std::thread::yield_now();
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct SpinGuard<'a, T> {
    lock: &'a SpinLock<T>,
}

impl<T> Deref for SpinGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: we hold the lock, so no other guard exists.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for SpinGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: we hold the lock, so no other guard exists.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T> Drop for SpinGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.flag.store(false, Ordering::Release);
    }
}

pub fn run(cfg: &Config) -> Run {
    let table = SpinLock::new(vec![0u64; cfg.keys]);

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
