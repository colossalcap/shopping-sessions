# Shopping Sessions

A fast Rust pipeline that turns raw shopping events, ad clicks and linked user IDs into two daily
Parquet tables: activity and revenue per person, and sessions credited to each ad campaign. It was
built for the Shopping Sessions track of the Builders buildathon in November 2026, where entries
are scored on how quickly they produce an exactly correct answer.

Our final entry (commit `8b3928e`) scored **0.99 s** on the practice board, on about 20 million
events. Practice scores there vary by around 20% between runs.

## What it does

1. Reads every CSV in parallel with SIMD parsing, including three timestamp formats and
   deliberately dirty rows.
2. Joins linked user IDs into people with a concurrent union-find.
3. Removes duplicate events, keeping the earliest ingested copy.
4. Splits each person's events into sessions at gaps of more than 30 minutes.
5. Credits each session to the latest ad click in the previous 7 days, and counts assists.
6. Writes Parquet files directly, with its own encoder and Snappy compressor.

There are no external crates.

## My part

This was a two-person entry with [Wamadx](https://github.com/Wamadx), who wrote the first version
and much of the core parser, hashing and link code. I worked on memory and data movement:

- a write-combining scatter that uses non-temporal stores
- a 16-byte ticket for deduplication, so each payload is written once
- a bitmap prefilter that lets unique events skip the exact lookup
- a Snappy compressor and dictionary encoding for the Parquet output, which took the user table
  from 78 MB to 17 MB on 20 million events
- a sliding window for campaign assists, which removed the slowdown on very active users
- releasing memory in parallel at exit, and prefetching user ID lookups

The full commit history is kept here. The original repository is
[Wamadx/Shopppppping_ssesh1](https://github.com/Wamadx/Shopppppping_ssesh1).

## Run it

The image builds with profile-guided optimisation and targets Cascade Lake CPUs, so it needs an
x86-64 processor with matching instructions.

```bash
docker build -t shopping-sessions .
docker run --rm -v "$PWD/data:/data:ro" -v "$PWD/output:/output" shopping-sessions
```

`data/` holds `events/`, `clicks/` and `links/` folders of CSV files, plus `products.csv`,
`campaigns.csv` and `manifest.json`. The container runs as user 1000, which needs write access to
`output/`. On the 1-million-event development dataset the output matches the reference answer
exactly.

## Layout

| File | What it holds |
|---|---|
| `src/main.rs` | The pipeline: links, dedup, sessions, attribution |
| `src/csv_ts.rs` | CSV scanning, timestamps, ID interning |
| `src/parquet.rs`, `src/snappy.rs` | Parquet writer and compressor |
| `src/sys.rs` | Huge-page allocator, file reading, fast exit |
| `src/bin/synth.rs` | Generates training data for the optimised build |
