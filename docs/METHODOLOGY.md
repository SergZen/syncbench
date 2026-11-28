# Methodology

This document defines the workload, the experimental controls, and the general
limitations. It contains no machine-specific numbers or configuration.

## 1. Question

> For a write-dominated aggregation with a fixed amount of arithmetic per
> update, which Rust synchronization strategy maximizes throughput, and why?

Secondary questions:

* How does throughput scale with thread count?
* How does contention (key-space size) change the ranking?
* Which strategy is best for the read-only pass that follows the aggregation?

## 2. Workload

The workload is a synthetic telemetry aggregation. All arithmetic is integer
and platform-independent, so results are reproducible bit for bit.

```
GOLDEN = 0x9E3779B97F4A7C15

splitmix64(z):
    z = z + GOLDEN
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
    z = (z ^ (z >> 27)) * 0x94D049BB133111EB
    return z ^ (z >> 31)

event(i):
    x = i ^ seed
    repeat `rounds` times:  x = splitmix64(x ^ (r * GOLDEN))
    key    = x % K
    weight = 1 + (splitmix64(x ^ 0xA5A5A5A5A5A5A5A5) & 7)

ingest:  table[key] = table[key] + weight        (one shared RMW per event)
query(q): acc += table[splitmix64(q ^ seed ^ 0x5DEECE66DD1CE2A5B) % K]
```

Defaults: `events = 500_000`, `keys = 4096`, `rounds = 8`, `queries = 500_000`,
`seed = 0xDEADBEEFCAFEF00D`.

`rounds = 8` means nine splitmix64 evaluations per event plus one `div` for the
modulo. This keeps the arithmetic a significant but not dominant fraction of
the cost: if synchronization dominated, every strategy would look equally bad;
if arithmetic dominated completely, the synchronization differences would
disappear into noise.

## 3. What is shared, who reads, who writes

| state | shared? | readers | writers | frequency |
|---|---|---|---|---|
| accumulator table (`K` slots) | yes (except strategies 12–13 during ingest) | every event (1 slot), every query (1 slot) | every event (1 slot) | one RMW per event, one read per query |
| channel queue | yes (strategy 12) | collector | workers | 1 message / 4096 events |
| per-thread partial table | no (strategies 12–13) | owning thread | owning thread | every event |
| event index range | no | owning thread | — | — |
| PRNG state | none — events are a pure function of the global index | — | — | — |

**Why this pattern.** Aggregation is the smallest workload that has the shape of
real shared-state code: a read-modify-write on a keyed structure, with a tunable
hot/cold split. Keeping the arithmetic fixed and only changing the
synchronization isolates the variable under test. Making the PRNG a pure
function of the global event index guarantees that every strategy — regardless
of chunking or thread count — processes exactly the same key/weight stream.

**Contention dial.** `K` controls the number of updates per slot: small `K`
means hot keys, large `K` means cold keys and a larger table.

## 4. Strategies and their critical sections

| strategy | critical section | shared-state cost per event |
|---|---|---|
| `baseline (Vec)` | none | 0 |
| `baseline (RefCell)` | `borrow_mut()` flag check | ~0 (no atomics) |
| `std::Mutex` | whole table | 2 atomic RMWs (lock/unlock), futex on contention |
| `parking_lot::Mutex` | whole table | 2 atomic RMWs, adaptive spin, futex fallback |
| `std::RwLock` | whole table (write) | 2+ atomic RMWs, futex on contention |
| `parking_lot::RwLock` | whole table (write) | 2+ atomic RMWs, adaptive |
| `AtomicU64 (packed)` | one counter | 1 atomic RMW (`lock xadd`) |
| `AtomicU64 (padded)` | one counter on its own line | 1 atomic RMW, 8× footprint |
| `DashMap` | one shard | hash + shard `RwLock` (2 RMWs) + update |
| `sharded Mutex` | one of `S` shards | 2 atomic RMWs + index math |
| `spinlock` | whole table | CAS + release store, `pause`, then yield |
| `channel (collector)` | none in workers; collector owns table | `send` per 4096 events |
| `local + merge` | none during ingest | 0 during ingest; `O(threads × K)` merge at end |

For the query phase, each strategy uses its natural read path: lock-free loads
for atomics and the baseline, `read()` for the RwLocks, `lock()` for the mutexes,
`get()` for `DashMap`, and plain loads for the strategies whose table is
immutable by then. This is intentional — comparing "same lock, different
implementation" would answer a different, less useful question.

## 5. Experimental design

### Fairness controls

1. **Fixed work per cell.** `events`, `rounds`, `keys`, and `queries` are
   identical across strategies. Only `threads` varies between rows.
2. **Fixed partitioning.** Event indices `0..events` are split into contiguous
   chunks of near-equal size (`chunk()` in `strategies/mod.rs`). No work
   stealing, no dynamic scheduling. Every strategy sees the same per-thread
   ranges.
3. **Synchronized start.** All workers wait on a `std::sync::Barrier`; the main
   thread releases them after spawning. Thread-creation skew is not attributed
   to any strategy.
4. **Same build.** `--release`, `lto = "thin"`, `codegen-units = 1`, no debug
   assertions in the hot loop (`debug_assert!` compiles out).
5. **Dead-code elimination defeated.** The accumulator is checksummed and
   returned, the table is passed through `std::hint::black_box`, and the query
   reduction is returned to the caller and black-boxed by the harness.
6. **Correctness gate.** Every run's checksum is compared with the
   single-threaded baseline. A mismatch aborts the sweep (and fails
   `tests/consistency.rs`). Timing a wrong answer is not a result.

### Timing boundaries

* **Ingest** — from `Instant::now()` immediately before spawning the scoped
  workers until the last worker has been joined. Includes thread creation,
  barrier wake-up, work, and join. This is the honest wall-clock cost of the
  parallel region; a strategy that needs more threads pays for them.
* **Query** — from before spawning the query workers until they are joined.
  The final reduction of per-thread sums happens after the timed window.
* **Merge / channel drain** — for `local + merge` and `channel (collector)`,
  the final merge and collector join are timed separately and added to ingest,
  because they are part of the algorithm.
* The checksum itself is computed outside the timed window.

### Statistical protocol

* One warm-up run per cell (page-in, allocator, branch predictor).
* Multiple timed runs per cell; the default sweep uses 5, the report-quality
  run uses 15.
* **Median** is the headline statistic; it is robust to occasional scheduler
  hiccups. Minimum and standard deviation are available in the CSV output.
* Every sample's checksum is asserted identical within a cell.

## 6. Reproducing

```bash
cargo test --release
cargo run --release --bin sweep -- --repeats 15
cargo bench --bench compare
```

## 7. General limitations

These bound what any measurement from this suite means.

1. **Results are hardware-dependent.** Cache sizes, core count, SMT, frequency
   scaling, and the OS scheduler all affect the ranking. Measure on the
   hardware you will deploy to.
2. **Shared or virtualized hosts add noise.** Run on a quiet machine and treat
   small differences as noise rather than signal.
3. **Algorithmic differences are part of the comparison.** `local + merge`,
   `channel`, and `sharded Mutex` differ in memory footprint and reduction
   shape, not only in lock choice. Read the memory cost alongside the
   throughput.
4. **The query phase's best case is structural.** `local + merge` and
   `channel` read a table that is immutable after ingest, so they need no
   synchronization at all. That is the correct engineering answer, not an
   unfair trick, but it means their query numbers measure "no lock" rather than
   "a faster lock".
5. **The channel strategy includes a serialized collector.** It will not scale
   past one core for the reduction by construction.
