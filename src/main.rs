//! Turns raw shopping events, ad clicks and linked user IDs into two daily Parquet tables.
//!
//! ```text
//! links ──────────────┐
//! events ─ dedup ─────┴─ group by person ─┐
//! clicks ─────────────── group by person ─┴─ sessions ─ user_daily, campaign_daily
//! ```

mod catalog;
mod clicks;
mod csv;
mod dedup;
mod events;
mod input;
// False positive on Windows: the thread-local initialisers there are already `const`.
#[allow(clippy::missing_const_for_thread_local)]
mod intern;
mod key;
mod links;
mod parallel;
mod parquet;
mod sessions;
mod snappy;
mod system;
mod tables;
mod thrift;
mod timestamp;

use std::path::{Path, PathBuf};
use std::time::Instant;
use std::{env, fs, io, thread};

use catalog::{Campaigns, Products, Window};
use links::Links;

struct Config {
    data: PathBuf,
    output: PathBuf,
    threads: usize,
    /// How much of a file a worker reads at a time. Tests use tiny values.
    chunk_bytes: usize,
    timing: bool,
}

impl Config {
    /// `shopping-sessions [DATA_DIR [OUTPUT_DIR]]`. The rest comes from environment variables.
    fn from_env() -> Self {
        let mut args = env::args_os().skip(1);
        let mut directory = |variable: &str, default: &str| {
            let path = args.next().or_else(|| env::var_os(variable));
            path.map_or_else(|| default.into(), PathBuf::from)
        };
        let positive = |variable: &str| {
            env::var(variable).ok().and_then(|v| v.parse::<usize>().ok()).filter(|&n| n > 0)
        };
        Self {
            data: directory("DATA_DIR", "/data"),
            output: directory("OUTPUT_DIR", "/output"),
            threads: positive("NCPU")
                .unwrap_or_else(|| thread::available_parallelism().map_or(4, usize::from)),
            // Small enough to stay in the L2 cache.
            chunk_bytes: positive("SHOP_CHUNK_BYTES").unwrap_or(256 * 1024),
            timing: positive("TIMING").is_some(),
        }
    }
}

fn main() {
    let config = Config::from_env();
    if let Err(error) = run(&config) {
        eprintln!("shopping-sessions: {error}");
        std::process::exit(1);
    }
    system::fast_exit(config.threads);
}

fn run(config: &Config) -> io::Result<()> {
    let Config { data, output, threads, .. } = config;
    let start = Instant::now();
    let window = Window::load(&data.join("manifest.json"))?;
    let products = Products::load(&data.join("products.csv"))?;
    let campaigns = Campaigns::load(&data.join("campaigns.csv"))?;
    intern::expect_input_bytes(input_bytes(data));

    // Events do not need the links until duplicates are gone, so load both at the same time.
    let (links, events) = thread::scope(|s| {
        let links = s.spawn(|| timed(config, "links", || Links::load(&data.join("links"), config)));
        let events = timed(config, "events", || {
            events::load(&data.join("events"), config, &window, &products)
        });
        (links.join().expect("link loading panicked"), events)
    });
    let (links, events) = (links?, events?);

    let events = timed(config, "group events", || events::by_person(events, &links, *threads));
    let clicks = timed(config, "clicks", || {
        clicks::load(&data.join("clicks"), config, &window, &campaigns, &links)
    })?;
    let totals = timed(config, "sessions", || {
        sessions::process(events, clicks, &window, &products, &campaigns, output, *threads)
    })?;
    parquet::write_campaign_daily(output, &totals, &campaigns, &window)?;
    if config.timing {
        eprintln!("{:<12} {:7.1} ms", "total", start.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(())
}

/// Reports how long `work` took if `TIMING` is set.
fn timed<T>(config: &Config, name: &str, work: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = work();
    if config.timing {
        eprintln!("{name:<12} {:7.1} ms", start.elapsed().as_secs_f64() * 1000.0);
    }
    result
}

/// Total size of the large input files.
fn input_bytes(data: &Path) -> u64 {
    ["events", "clicks", "links"]
        .iter()
        .filter_map(|dir| fs::read_dir(data.join(dir)).ok())
        .flat_map(|entries| entries.flatten())
        .filter_map(|entry| entry.metadata().ok())
        .map(|metadata| metadata.len())
        .sum()
}
