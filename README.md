# syncbench

## Requirements

- Rust stable (1.86 or newer)
- A release build; debug timings are not meaningful

## Run everything

```bash
./scripts/run_all.sh
```

The script runs, in order:

1. the correctness tests (`cargo test --release`);
2. the full thread-count × key-space sweep;
3. the criterion regression bench.

## Run individual benchmarks

```bash
# correctness gate: every strategy must compute the identical result
cargo test --release

# full sweep: Markdown table to stdout
cargo run --release --bin sweep -- --repeats 15

# quick smoke run
cargo run --release --bin sweep -- --quick

# criterion regression bench
cargo bench --bench compare
```

## Sweep options

```text
--quick                 small matrix for a smoke run
--repeats N             timed samples per cell        (default 5)
--warmup N              untimed samples per cell      (default 1)
--events N              events per ingest phase       (default 500000)
--queries N             lookups per query phase       (default 500000)
--rounds N              arithmetic rounds per event   (default 8)
--seed N                workload seed
--threads 1,2,4,8       thread counts for the scaling matrix
--keys 64,4096,262144   key spaces for the contention matrix
--contention-events N   events per contention cell    (default 300000)
--csv PATH              also write CSV here
--md PATH               also write Markdown here
```

The sweep prints a Markdown table to stdout. Use `--csv` or `--md` to save the
output to a file.

## Criterion options

```bash
cargo bench --bench compare -- --test   # validate the bench without measuring
cargo bench --bench compare             # measure
```
