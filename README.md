# Shopping Sessions

[![CI](https://github.com/colossalcap/shopping-sessions/actions/workflows/ci.yml/badge.svg)](https://github.com/colossalcap/shopping-sessions/actions/workflows/ci.yml)

A fast data pipeline, written in Rust, that shows which ad campaigns led people to shop.

It reads raw shopping events, ad clicks and linked user IDs from CSV files. It works out which IDs
belong to the same person, groups their activity into sessions, and credits each session to an ad
campaign. The result is two daily Parquet tables, ready for analysis.

It was built for the Shopping Sessions track of the Builders buildathon in November 2026, where an
entry must be exactly correct and is then ranked by speed. Our final entry processed about
**20 million events in 0.99 seconds** on the practice board.

## How it works

```mermaid
flowchart LR
    L[Linked user IDs] --> P[Find the people<br>behind the IDs]
    E[Shopping events] --> D[Remove duplicates]
    C[Ad clicks] --> G
    P --> G[Group by person]
    D --> G
    G --> S[Split into sessions<br>and credit campaigns]
    S --> U[(user_daily)]
    S --> A[(campaign_daily)]
```

1. **Read.** All CSV files are parsed in parallel, 64 bytes at a time. Broken rows are skipped.
2. **Link.** User IDs that belong together, directly or through other IDs, become one person.
3. **Deduplicate.** If an event appears more than once, only the earliest received copy counts.
4. **Sessionise.** A pause of more than 30 minutes starts a new session.
5. **Credit.** A session goes to the last ad clicked in the 7 days before it began, or to `organic`
   if there was none. Every campaign clicked in that time, including the credited one, also gets an
   assist.
6. **Write.** The tables are encoded and compressed directly, without a Parquet library.

### Output

| Table | One row per | Columns |
|---|---|---|
| `user_daily` | person and day | `user_id`, `day`, `sessions`, `events`, `revenue_cents`, `top_category` |
| `campaign_daily` | campaign and day | `campaign_id`, `channel`, `day`, `sessions`, `purchasing_sessions`, `revenue_cents`, `assisted_sessions` |

## Try it

You need [Rust](https://rustup.rs) 1.88 or newer. Generate a sample dataset with a million events,
then run the pipeline on it:

```bash
cargo run --release --bin synth -- sample
cargo run --release -- sample output
```

The tables appear in `output/user_daily/` and `output/campaign_daily/`. You can open them with any
tool that reads Parquet, such as [DuckDB](https://duckdb.org):

```bash
duckdb -c "SELECT * FROM 'output/campaign_daily/*.parquet' ORDER BY revenue_cents DESC LIMIT 10"
```

### Fastest build

The Docker image is tuned with a trial run on sample data (profile-guided optimisation). It needs an
x86-64 processor with AVX2 and BMI2, which most have had since about 2015.

```bash
docker build -t shopping-sessions .
mkdir -p output && chmod 777 output
docker run --rm -v "$PWD/sample:/data:ro" -v "$PWD/output:/output" shopping-sessions
```

### Input and settings

The input folder holds `events/`, `clicks/` and `links/` with CSV files, plus `products.csv`,
`campaigns.csv` and `manifest.json`, which sets the time window.

| Variable | Meaning | Default |
|---|---|---|
| `DATA_DIR` | Input folder, unless given as the first argument | `/data` |
| `OUTPUT_DIR` | Output folder, unless given as the second argument | `/output` |
| `NCPU` | Number of threads | All processors |
| `TIMING` | Set to `1` to print how long each stage takes | Off |

## Why it is fast

- **Little copying.** Events stay in place while duplicates are found. Only a 16-byte ticket for each
  one is sorted into groups.
- **Memory-aware.** Data is moved in full cache lines, stored in huge pages, and fetched shortly before
  it is needed.
- **Few locks.** Threads share work through queues and lock-free tables instead of waiting for each
  other.
- **No runtime dependencies.** The CSV reader, hash tables, Parquet writer and Snappy compressor are
  written for this job.

Speed varies with the machine: practice scores for the same code differed by around 20% between runs.
The 0.99 seconds was measured on commit `8b3928e`.

## Testing

```bash
cargo test
```

The end-to-end tests create random, deliberately messy datasets and compare every output row with a
second, much simpler implementation of the same rules. They use several thread counts and tiny read
sizes, so that rows are split in awkward places. An independent Parquet library reads the files back.
Unit tests cover the parsers, tables and encoders. On the buildathon's development dataset of 1 million
events, the output matches the official answer exactly.

Every push to `main` runs these tests with and without the processor-specific code, and builds and
runs the Docker image.

## Code guide

| File | Purpose |
|---|---|
| `main.rs` | Settings and the order of the stages |
| `input.rs`, `csv.rs`, `timestamp.rs` | Reading files, rows and times |
| `key.rs`, `intern.rs` | Packing IDs into 8 bytes |
| `links.rs` | Finding the people behind linked IDs |
| `events.rs`, `dedup.rs` | Reading events and removing duplicates |
| `clicks.rs`, `catalog.rs` | Ad clicks, products and campaigns |
| `sessions.rs` | Sessions, revenue and campaign credit |
| `parquet.rs`, `thrift.rs`, `snappy.rs` | Writing the output tables |
| `parallel.rs`, `tables.rs`, `system.rs` | Threads, hash tables and memory |
| `bin/synth.rs` | Sample data generator |

## Credits

This was a two-person entry with [Wamadx](https://github.com/Wamadx), who wrote the first version and
much of the core parsing, hashing and linking code. The original repository is
[Wamadx/Shopppppping_ssesh1](https://github.com/Wamadx/Shopppppping_ssesh1), and its full history is
kept here.

I worked on memory use and data movement:

- moving data between threads in full cache lines that bypass the cache
- the 16-byte tickets for finding duplicates, and a filter that lets unique events skip the exact check
- the Snappy compressor and dictionary encoding, which cut the user table from 78 MB to 17 MB on
  20 million events
- a sliding window for assists, which removed a slowdown on very active users
- fetching user IDs ahead of time, and releasing memory in parallel at the end

After the event I split the code into modules, added the tests and automatic checks, and fixed a crash
on data with many long user IDs.
