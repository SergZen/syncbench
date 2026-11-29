# Overview for reviewers

This document explains what the program does, why it is built the way it is,
and how it was tested. It deliberately contains no recorded benchmark numbers or
machine configuration: absolute timings are hardware-dependent, so the
repository ships the harness rather than a frozen result set. Run the sweep to
produce numbers for your own machine.

## 1. What the program does

`syncbench` is a Rust benchmark harness that compares synchronization
strategies for one shared-state workload. It is not a micro-benchmark of
individual lock instructions; it measures complete strategies end to end.

The workload has two phases:

1. **Ingest** — a write-dominated aggregation. A stream of events is mapped to
   one of `K` accumulator slots, and each event performs one
   read-modify-write of its slot. This is the synchronized operation under
   test.
2. **Query** — a read-only pass over the resulting table. It exists because
   reader/writer primitives are often chosen for read-mostly data, and the
   write-only phase would not test that claim.

Thirteen strategies are compared:

| family | strategies |
|---|---|
| baseline | plain `Vec`, `RefCell<Vec>` |
| exclusive locks | `std::sync::Mutex`, `parking_lot::Mutex` |
| reader/writer locks | `std::sync::RwLock`, `parking_lot::RwLock` |
| atomics | packed `AtomicU64`, cache-line-padded `AtomicU64` |
| concurrent map | `DashMap` |
| granularity | keyspace sharded across `Mutex`es |
| spin | hand-rolled `AtomicBool` test-and-test-and-set lock |
| message passing | per-thread batches over `crossbeam_channel` to one collector |
| no shared writes | per-thread tables merged once at the end |

The program exposes two front ends:

* `src/bin/sweep.rs` — runs a matrix of strategies × thread counts × key-space
  sizes, prints Markdown, and optionally writes CSV/Markdown. This is the
  primary harness.
* `benches/compare.rs` — a criterion 0.8 benchmark for regression tracking on
  fixed configurations.

The library (`src/lib.rs`, `src/strategies/`, `src/work.rs`) contains the
workload, the strategy implementations, and the measurement primitives.

## 2. Why it is built this way

### 2.1 Why an aggregation workload

Aggregation is the smallest realistic pattern that has genuinely shared mutable
state: a keyed read-modify-write. It has three properties the comparison needs:

* the synchronization cost is separable from the arithmetic;
* contention is tunable through the key-space size, without changing the code;
* the same shape appears in counters, histograms, telemetry, caches, and
  per-key accumulators, so the result is transferable.

A pure counter benchmark would only test one hot word; a hash-map benchmark
would confound synchronization with hashing. Aggregation with a tunable `K`
separates those effects.

### 2.2 Why the workload is deterministic integer arithmetic

Every event is derived from its **global index** through splitmix64, a bijective
integer mixer. This has two consequences:

* **Reproducibility.** There is no floating point, so there is no libm or
  architecture variance. Every strategy must produce a bit-identical
  accumulator, which makes correctness a hard precondition rather than an
  afterthought.
* **Fairness.** Because the key and weight depend only on the global index, the
  event stream is identical regardless of thread count or chunking. A strategy
  cannot accidentally receive a "cheaper" stream.

### 2.3 Why contiguous chunks, a barrier, and `thread::scope`

* **Contiguous chunks** give every worker exactly the same amount of work and
  avoid work-stealing effects. A scheduler that dynamically redistributes work
  would make thread-count comparisons depend on the scheduler rather than the
  strategy.
* **A start barrier** releases all workers together, so thread-creation skew is
  not attributed to any strategy.
* **`thread::scope`** keeps the code safe and avoids `'static` requirements,
  without pulling in a thread-pool runtime such as rayon. A pool would add its
  own scheduling and wake-up behaviour, which is exactly the kind of confound
  this benchmark is trying to avoid.

The timed window deliberately includes spawning, the barrier, the work, and
joining. That is the honest wall-clock cost of the parallel region: a strategy
that needs more threads should pay for them.

### 2.4 Why a common `Run` contract and an enum dispatch

Every strategy returns the same `Run { ingest, query, table, sink }`. That gives
the harness one place to compute the checksum, one place to apply statistics,
and one place to compare strategies. It also makes the correctness gate
uniform: if any strategy disagrees with the baseline, the run fails before any
timing is reported.

### 2.5 Why both "same structure, different lock" and "different algorithm"

The question is which *strategy* to use, not which lock implementation is
fastest in isolation. So the set includes:

* the same table guarded by different locks (mutex, RwLock, spinlock);
* the same table with different granularity (one lock vs sharded locks);
* different data structures (dense atomic array vs hash map);
* different algorithms (shared writes vs per-thread accumulation vs message
  passing).

These differ in memory footprint and reduction shape, not only in lock choice.
The report and the methodology document say so explicitly, because the memory
cost must be read alongside the throughput. A reviewer should not interpret
"per-thread accumulation wins" as "locks are always wrong"; it means "if you can
afford `threads × keys` memory and the reduction is associative, do not share
mutable state".

### 2.6 Why `Relaxed` atomics

The accumulator is a pure reduction. `fetch_add` is atomic at any ordering, and
no other memory is published through the counter, so no acquire/release pairing
is required. `Relaxed` states that intent and avoids the fences that `SeqCst`
would add on weakly ordered architectures. On x86-64 the emitted instruction is
the same; the choice matters for portability and for documenting the reasoning.

### 2.7 Why packed and padded atomics are both present

Packed counters place several keys on one cache line; padded counters give each
key its own line. This isolates the false-sharing trade-off from the atomic
operation itself. Padding removes cross-core line bouncing but multiplies the
footprint, which matters once the table no longer fits in cache. Including both
makes the trade-off measurable instead of asserted.

### 2.8 Why the query phase uses each strategy's natural read path

The query phase asks "how would this strategy read the data it just built?" So
atomics use relaxed loads, the RwLocks use `read()`, the mutexes use `lock()`,
`DashMap` uses `get()`, and the strategies whose table is immutable after
ingest use plain loads. Comparing "the same lock, but a different
implementation" would answer a narrower and less useful question.

### 2.9 Why a custom harness in addition to criterion

Criterion is excellent at answering "did this configuration get slower since the
last commit?". It is not designed to produce a thread-count × key-space matrix
with machine-readable output. The sweep binary does that and is the source of
the tables; criterion is kept for regression tracking. Both are included, and
the README says which one to use for which purpose.

## 3. How it is tested

Testing covers two independent concerns: **does each strategy compute the right
answer**, and **is the measurement methodology sound**.

### 3.1 Correctness

* `tests/consistency.rs` runs all thirteen strategies across key spaces
  `{1, 2, 7, 64, 1024}` and thread counts `{1, 2, 3, 5}` and asserts that both
  the accumulator checksum and the query-phase reduction match the
  single-threaded baseline exactly.
* Edge cases are covered: more threads than events, a single-key table, and
  configuration validation (zero keys, zero threads, zero events).
* Unit tests cover the workload primitives: a known splitmix64 vector, weight
  bounds, checksum sensitivity to a single bit flip, and exact partitioning of
  event ranges (no gaps, no overlap, for all small sizes).
* At runtime, the sweep recomputes the checksum for every repeat and every
  strategy in a cell. A mismatch between repeats or against the baseline aborts
  the run with a non-zero exit code. Timing a wrong answer is treated as a
  failure, not a result.

### 3.2 Measurement methodology

* **Fixed work per cell.** Events, arithmetic rounds, key space, and query count
  are identical across strategies. Only the thread count varies between rows.
* **Warm-up plus repeated samples.** Each cell runs one untimed warm-up and
  several timed repeats. The median is the headline statistic; minimum and
  standard deviation are written to CSV.
* **Separate matrices.** One matrix varies thread count at a fixed key space;
  another varies key space at a fixed thread count. This separates scaling from
  contention.
* **Dead-code elimination is prevented.** The accumulator is checksummed, the
  table is passed through `std::hint::black_box`, and the query reduction is
  returned to the caller and black-boxed by the harness.
* **Release build.** `--release` with thin LTO and a single codegen unit, so the
  measured code is the optimized code.
* **Algorithmic costs are included.** For per-thread accumulation the final
  merge is timed and added to ingest; for the channel strategy the collector
  drain is timed and added. Neither is hidden outside the measurement.
* **Criterion smoke test.** `cargo bench --bench compare -- --test` validates
  the bench harness without spending time on measurement.

### 3.3 What the tests do not claim

* They do not claim a universal winner. Absolute numbers depend on cache sizes,
  core count, SMT, frequency scaling, and the scheduler. The repository
  intentionally does not freeze a result set for that reason.
* They do not treat algorithmic differences as lock differences. Memory
  footprint and reduction shape are reported as part of the strategy.
* They do not hide the structural advantage of immutable data in the query
  phase. Strategies that finish ingest with an immutable table need no lock at
  all; that is the correct engineering answer, and it is stated explicitly.

## 4. How to verify it

```bash
cargo test --release
cargo run --release --bin sweep -- --quick
cargo run --release --bin sweep -- --repeats 15
cargo bench --bench compare -- --test
```

The first command is the correctness gate; the second is a fast smoke run; the
third produces the full matrix; the fourth validates the criterion bench.

## 5. Questions a reviewer is likely to ask

**"Why not just use rayon?"**
Rayon would add a work-stealing scheduler and its own wake-up behaviour. That
would confound the synchronization strategy with the scheduler. Contiguous
chunks plus scoped threads keep the comparison controlled.

**"Why is a mutex slower than one thread?"**
Because all events contend on one lock word. Under contention the waiter is
parked and the unlocker wakes it, so throughput collapses to roughly one
critical section per scheduler round trip. The harness shows this rather than
assuming it.

**"Why doesn't the RwLock win on the read-only phase?"**
Because acquiring a read lock is not a read: it increments a shared reader
count, which is an atomic read-modify-write on the lock word. Readers therefore
write the same cache line and serialize. Genuine read scalability requires that
reads not mutate shared state — an immutable snapshot, RCU, a seqlock, or
per-CPU copies.

**"Why do padded atomics not always win?"**
Padding removes false sharing but multiplies the table footprint. Once the
padded table no longer fits in cache, the added misses can outweigh the removed
coherence traffic. The benchmark includes both layouts so the trade-off is
visible.

**"Is the comparison fair if some strategies use a different algorithm?"**
Yes, because the question is which strategy to use, not which lock is fastest in
isolation. The differences in memory footprint and reduction shape are
documented and should be read alongside the throughput.

**"How do I know the strategies compute the same thing?"**
Every strategy must match the single-threaded baseline's checksum, both in the
test suite and at runtime in the sweep. A mismatch aborts the run.
