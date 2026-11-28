//! Thread-count × key-space sweep, emitting CSV and Markdown.
//!
//! Usage:
//! ```text
//! cargo run --release --bin sweep -- [options]
//!
//!   --quick                 small matrix for a smoke run
//!   --repeats N             timed samples per cell        (default 5)
//!   --warmup N              untimed samples per cell      (default 1)
//!   --events N              events per ingest phase       (default 500000)
//!   --queries N             lookups per query phase       (default 500000)
//!   --rounds N              arithmetic rounds per event   (default 8)
//!   --seed N                workload seed                 (default 0xDEADBEEFCAFEF00D)
//!   --threads 1,2,4,8       thread counts for the scaling matrix
//!   --keys 64,4096,262144   key spaces for the contention matrix
//!   --contention-events N   events per contention cell    (default 300000)
//!   --csv PATH              write CSV here
//!   --md PATH               write Markdown here
//! ```

use std::fmt::Write as _;
use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use syncbench::bench::{measure, Sample, Summary};
use syncbench::{Config, Strategy};

const DEFAULT_SEED: u64 = 0xDEAD_BEEF_CAFE_F00D;
/// Thread count used for the fixed-thread contention matrix.
const CONTENTION_THREADS: usize = 2;

#[derive(Debug)]
struct Args {
    quick: bool,
    repeats: usize,
    warmup: usize,
    events: usize,
    queries: usize,
    rounds: u32,
    seed: u64,
    threads: Vec<usize>,
    contention_keys: Vec<usize>,
    contention_events: usize,
    csv: Option<PathBuf>,
    md: Option<PathBuf>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            quick: false,
            repeats: 5,
            warmup: 1,
            events: 500_000,
            queries: 500_000,
            rounds: 8,
            seed: DEFAULT_SEED,
            threads: vec![1, 2, 4, 8],
            contention_keys: vec![64, 4096, 262_144],
            contention_events: 300_000,
            csv: None,
            md: None,
        }
    }
}

fn parse_usize(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, String> {
    let raw = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
    raw.parse()
        .map_err(|e| format!("{flag}: invalid number {raw:?}: {e}"))
}

fn parse_list(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<Vec<usize>, String> {
    let raw = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
    raw.split(',')
        .map(|part| {
            part.trim()
                .parse::<usize>()
                .map_err(|e| format!("{flag}: invalid value {part:?}: {e}"))
        })
        .collect()
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut it = std::env::args().skip(1);

    while let Some(flag) = it.next() {
        match flag.as_str() {
            "--quick" => args.quick = true,
            "--repeats" => args.repeats = parse_usize(&mut it, "--repeats")?,
            "--warmup" => args.warmup = parse_usize(&mut it, "--warmup")?,
            "--events" => args.events = parse_usize(&mut it, "--events")?,
            "--queries" => args.queries = parse_usize(&mut it, "--queries")?,
            "--rounds" => args.rounds = parse_usize(&mut it, "--rounds")? as u32,
            "--seed" => {
                let raw = it.next().ok_or("--seed needs a value")?;
                args.seed = if let Some(hex) = raw.strip_prefix("0x") {
                    u64::from_str_radix(hex, 16)
                } else {
                    raw.parse()
                }
                .map_err(|e| format!("--seed: invalid number {raw:?}: {e}"))?;
            }
            "--threads" => args.threads = parse_list(&mut it, "--threads")?,
            "--keys" => args.contention_keys = parse_list(&mut it, "--keys")?,
            "--contention-events" => {
                args.contention_events = parse_usize(&mut it, "--contention-events")?
            }
            "--csv" => {
                args.csv = Some(PathBuf::from(it.next().ok_or("--csv needs a path")?));
            }
            "--md" => {
                args.md = Some(PathBuf::from(it.next().ok_or("--md needs a path")?));
            }
            "-h" | "--help" => {
                print!("{}", HELP);
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    if args.quick {
        args.events = args.events.min(100_000);
        args.queries = args.queries.min(100_000);
        args.contention_events = args.contention_events.min(100_000);
        args.repeats = args.repeats.min(3);
        args.threads = vec![1, 2];
        args.contention_keys = vec![64, 4096];
    }

    if args.threads.is_empty() || args.contention_keys.is_empty() {
        return Err("thread and key lists must not be empty".into());
    }
    if args.repeats == 0 {
        return Err("--repeats must be > 0".into());
    }
    Ok(args)
}

const HELP: &str = "\
syncbench sweep — thread-count × key-space benchmark matrix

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
  --csv PATH              write CSV here
  --md PATH               write Markdown here
";

#[derive(Debug)]
struct Row {
    matrix: &'static str,
    strategy: Strategy,
    threads: usize,
    keys: usize,
    events: usize,
    rounds: u32,
    summary: Summary,
    verified: bool,
    speedup: f64,
    scaling: f64,
}

fn run_one(strategy: Strategy, cfg: &Config, warmup: usize, repeats: usize) -> Summary {
    cfg.validate().expect("invalid configuration");
    measure(warmup, repeats, || {
        let run = strategy.run(cfg);
        let checksum = run.checksum();
        // Keep the table alive past the checksum and force the optimizer to
        // treat the query reduction as observable.
        black_box(&run.table);
        Sample {
            ingest: run.ingest,
            query: run.query,
            checksum,
            sink: run.sink,
        }
    })
}

/// One cell of the sweep matrix: which rows to run, at what size.
#[derive(Clone, Copy, Debug)]
struct Cell {
    matrix: &'static str,
    threads: usize,
    keys: usize,
    events: usize,
}

fn push_rows(rows: &mut Vec<Row>, cell: Cell, args: &Args) {
    for strategy in Strategy::ALL {
        let cfg = Config {
            events: cell.events,
            keys: cell.keys,
            rounds: args.rounds,
            queries: cell.events,
            threads: cell.threads,
            seed: args.seed,
        };
        eprintln!(
            "[{}] {:<22} threads={} keys={}",
            cell.matrix,
            strategy.name(),
            cell.threads,
            cell.keys
        );
        let summary = run_one(strategy, &cfg, args.warmup, args.repeats);
        rows.push(Row {
            matrix: cell.matrix,
            strategy,
            threads: cell.threads,
            keys: cell.keys,
            events: cell.events,
            rounds: args.rounds,
            summary,
            verified: false,
            speedup: f64::NAN,
            scaling: f64::NAN,
        });
    }
}

fn finalize(rows: &mut [Row]) {
    for i in 0..rows.len() {
        let matrix = rows[i].matrix;
        let keys = rows[i].keys;
        let events = rows[i].events;
        let rounds = rows[i].rounds;
        let strategy = rows[i].strategy;
        let ingest = rows[i].summary.ingest.median.as_secs_f64();
        let checksum = rows[i].summary.checksum;

        let same_cell = |r: &Row| {
            r.matrix == matrix && r.keys == keys && r.events == events && r.rounds == rounds
        };

        let baseline = rows
            .iter()
            .find(|r| same_cell(r) && r.strategy == Strategy::Baseline)
            .map(|r| (r.summary.ingest.median.as_secs_f64(), r.summary.checksum));

        let one_thread = rows
            .iter()
            .find(|r| same_cell(r) && r.strategy == strategy && r.threads == 1)
            .map(|r| r.summary.ingest.median.as_secs_f64());

        rows[i].speedup = match baseline {
            Some((b, _)) => b / ingest,
            None => f64::NAN,
        };
        // The single-threaded baselines ignore `cfg.threads` by construction, so
        // their scaling is exactly 1 by definition rather than a noisy ratio.
        rows[i].scaling = match strategy {
            Strategy::Baseline | Strategy::BaselineRefCell => 1.0,
            _ => match one_thread {
                Some(t1) => t1 / ingest,
                None => f64::NAN,
            },
        };
        rows[i].verified = matches!(baseline, Some((_, c)) if c == checksum);
    }
}

/// Format a ratio, or an em dash when the cell does not apply.
fn ratio(x: f64) -> String {
    if x.is_finite() {
        format!("{x:.2}×")
    } else {
        "—".to_string()
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn rate(items: usize, d: Duration) -> f64 {
    items as f64 / d.as_secs_f64() / 1e6
}

fn render_csv(rows: &[Row], args: &Args) -> String {
    let mut out = String::new();
    writeln!(
        out,
        "matrix,strategy,threads,keys,events,rounds,repeats,warmup,\
         ingest_median_ms,ingest_min_ms,ingest_stdev_ms,ingest_mevents_per_s,\
         query_median_ms,query_min_ms,query_stdev_ms,query_mlookups_per_s,\
         checksum,speedup_vs_baseline,scaling_vs_1t,verified"
    )
    .unwrap();

    for r in rows {
        writeln!(
            out,
            "{},{},{},{},{},{},{},{},{:.4},{:.4},{:.4},{:.3},{:.4},{:.4},{:.4},{:.3},{:#018x},{:.3},{:.3},{}",
            r.matrix,
            r.strategy.slug(),
            r.threads,
            r.keys,
            r.events,
            r.rounds,
            args.repeats,
            args.warmup,
            ms(r.summary.ingest.median),
            ms(r.summary.ingest.min),
            ms(r.summary.ingest.stdev),
            rate(r.events, r.summary.ingest.median),
            ms(r.summary.query.median),
            ms(r.summary.query.min),
            ms(r.summary.query.stdev),
            rate(r.events, r.summary.query.median),
            r.summary.checksum,
            r.speedup,
            r.scaling,
            r.verified,
        )
        .unwrap();
    }
    out
}

fn render_md(rows: &[Row], args: &Args) -> String {
    let mut out = String::new();
    writeln!(out, "# syncbench — raw measured results\n").unwrap();
    writeln!(
        out,
        "Generated by `cargo run --release --bin sweep`. This file contains the \
         raw tables only.\n"
    )
    .unwrap();
    writeln!(out, "| parameter | value |").unwrap();
    writeln!(out, "|---|---|").unwrap();
    writeln!(out, "| seed | `{:#018x}` |", args.seed).unwrap();
    writeln!(out, "| rounds per event | {} |", args.rounds).unwrap();
    writeln!(out, "| warm-up runs | {} |", args.warmup).unwrap();
    writeln!(out, "| timed repeats | {} |", args.repeats).unwrap();
    writeln!(out, "| events (scaling) | {} |", args.events).unwrap();
    writeln!(out, "| events (contention) | {} |", args.contention_events).unwrap();
    writeln!(out, "| lookups | {} |", args.queries).unwrap();
    writeln!(out, "| threads (scaling) | {:?} |", args.threads).unwrap();
    writeln!(out, "| keys (contention) | {:?} |", args.contention_keys).unwrap();
    writeln!(out).unwrap();
    writeln!(
        out,
        "`vs baseline` = single-threaded `baseline (Vec)` ingest time / row ingest time \
         (>1 means faster than the reference). `vs 1t` = same strategy at 1 thread / row \
         (>1 means parallel speed-up; <1 means the strategy got slower).\n"
    )
    .unwrap();

    for matrix in ["scaling", "contention"] {
        let selected: Vec<&Row> = rows.iter().filter(|r| r.matrix == matrix).collect();
        if selected.is_empty() {
            continue;
        }
        let title = if matrix == "scaling" {
            "Scaling — fixed key space, varying thread count"
        } else {
            "Contention — fixed thread count, varying key space"
        };
        writeln!(out, "## {title}\n").unwrap();
        writeln!(
            out,
            "| strategy | threads | keys | ingest median (ms) | ingest (M ev/s) | \
             query median (ms) | query (M lookups/s) | vs baseline | vs 1t | checksum | ok |"
        )
        .unwrap();
        writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|").unwrap();
        for r in selected {
            writeln!(
                out,
                "| {} | {} | {} | {:.2} | {:.1} | {:.2} | {:.1} | {} | {} | `{:#018x}` | {} |",
                r.strategy.name(),
                r.threads,
                r.keys,
                ms(r.summary.ingest.median),
                rate(r.events, r.summary.ingest.median),
                ms(r.summary.query.median),
                rate(r.events, r.summary.query.median),
                ratio(r.speedup),
                ratio(r.scaling),
                r.summary.checksum,
                if r.verified { "yes" } else { "NO" },
            )
            .unwrap();
        }
        writeln!(out).unwrap();
    }

    out
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}\n\n{HELP}");
            return ExitCode::FAILURE;
        }
    };

    let mut rows = Vec::new();

    for &threads in &args.threads {
        push_rows(
            &mut rows,
            Cell {
                matrix: "scaling",
                threads,
                keys: 4096,
                events: args.events,
            },
            &args,
        );
    }

    for &keys in &args.contention_keys {
        push_rows(
            &mut rows,
            Cell {
                matrix: "contention",
                threads: CONTENTION_THREADS,
                keys,
                events: args.contention_events,
            },
            &args,
        );
    }

    finalize(&mut rows);

    if rows.iter().any(|r| !r.verified) {
        eprintln!(
            "FATAL: at least one strategy produced a checksum that differs from the baseline"
        );
        for r in rows.iter().filter(|r| !r.verified) {
            eprintln!(
                "  {} threads={} keys={} checksum={:#018x}",
                r.strategy.name(),
                r.threads,
                r.keys,
                r.summary.checksum
            );
        }
        return ExitCode::FAILURE;
    }

    let md = render_md(&rows, &args);
    let csv = render_csv(&rows, &args);

    print!("{md}");

    if let Some(path) = &args.md {
        if let Err(e) = fs::write(path, &md) {
            eprintln!("error writing {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
        eprintln!("wrote {}", path.display());
    }
    if let Some(path) = &args.csv {
        if let Err(e) = fs::write(path, &csv) {
            eprintln!("error writing {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
        eprintln!("wrote {}", path.display());
    }

    ExitCode::SUCCESS
}
