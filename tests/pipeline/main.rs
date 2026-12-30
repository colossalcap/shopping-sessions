//! End-to-end tests: run the real binary on small datasets and check the Parquet files it writes.

mod dataset;
mod output;
mod reference;

use std::process::{Command, Output};

use dataset::Dataset;
use output::Tables;

fn launch(ds: &Dataset, env: &[(&str, &str)]) -> Output {
    let _ = std::fs::remove_dir_all(ds.output());
    Command::new(env!("CARGO_BIN_EXE_shopping-sessions"))
        .args([ds.data(), ds.output()])
        .envs(env.iter().copied())
        .output()
        .unwrap()
}

fn run(ds: &Dataset, env: &[(&str, &str)]) -> Tables {
    let result = launch(ds, env);
    assert!(result.status.success(), "{env:?}: {}", String::from_utf8_lossy(&result.stderr));
    Tables::read(&ds.output())
}

/// Runs a dataset that should be rejected and returns the error message.
fn rejection(ds: &Dataset) -> String {
    let result = launch(ds, &[]);
    assert_eq!(result.status.code(), Some(1), "expected a clean exit with status 1");
    String::from_utf8(result.stderr).unwrap()
}

fn view(id: &str, user: &str, ts: &str) -> String {
    format!("{id},{user},{ts},{ts},view,p1,")
}

#[test]
fn matches_reference_on_random_data() {
    for seed in 0..12 {
        let ds = dataset::random(seed, 1500, false);
        let expected = reference::run(&ds.data());
        assert!(
            expected.users.len() > 100 && expected.campaigns.len() > 20,
            "dataset is too quiet"
        );
        // Tiny chunks put a chunk boundary inside almost every row.
        for env in [
            &[("NCPU", "1")][..],
            &[("NCPU", "4"), ("SHOP_CHUNK_BYTES", "97")],
            &[("NCPU", "24"), ("SHOP_CHUNK_BYTES", "1000")],
        ] {
            assert_eq!(run(&ds, env), expected, "seed {seed}, {env:?}");
        }
    }
}

#[test]
fn matches_reference_when_ingest_times_have_milliseconds() {
    for seed in 100..106 {
        let ds = dataset::random(seed, 1500, true);
        let expected = reference::run(&ds.data());
        assert_eq!(
            run(&ds, &[("NCPU", "4"), ("SHOP_CHUNK_BYTES", "500")]),
            expected,
            "seed {seed}"
        );
    }
}

#[test]
fn a_gap_of_exactly_thirty_minutes_continues_the_session() {
    let ds = Dataset::new();
    ds.events(
        &[
            view("e1", "u1", "1790848800000"),
            view("e2", "u1", "1790850600000"), // 30 min later
            view("e3", "u1", "1790852400001"), // 30 min and 1 ms later
        ]
        .map(|row| row.replace("1790852400001,1790852400001", "1790852400001,1790852400000")),
    );
    let users = run(&ds, &[]).users;
    assert_eq!((users[0].sessions, users[0].events), (2, 3));
}

#[test]
fn an_empty_dataset_still_writes_both_tables() {
    let tables = run(&Dataset::new(), &[]);
    assert_eq!(tables, Tables { users: vec![], campaigns: vec![] });
}

#[test]
fn many_distinct_long_user_ids() {
    let ds = Dataset::new();
    let user = |i: u128| {
        format!("u{:032x}", (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835))
    };
    let rows: Vec<String> =
        (0..80_000).map(|i| view(&format!("e{i}"), &user(i), "2026-10-01T10:00:00Z")).collect();
    ds.events(&rows);
    let users = run(&ds, &[]).users;
    assert_eq!(users.len(), 80_000);
    assert!(users.iter().all(|u| u.events == 1));
}

#[test]
fn rejects_a_window_longer_than_the_time_encoding() {
    let ds = Dataset::new();
    ds.window("2026-10-01T00:00:00Z", "2026-12-15T00:00:00Z");
    let message = rejection(&ds);
    assert!(message.contains("window") && message.contains("42 days"), "{message}");
}

#[test]
fn rejects_more_categories_than_fit_in_an_event() {
    let ds = Dataset::new();
    let rows: Vec<String> = (0..300).map(|i| format!("p{i},category {i}")).collect();
    ds.products(&rows);
    let message = rejection(&ds);
    assert!(message.contains("products.csv") && message.contains("254 categories"), "{message}");
}

#[test]
fn names_the_missing_file() {
    let ds = Dataset::new();
    std::fs::remove_file(ds.data().join("campaigns.csv")).unwrap();
    let message = rejection(&ds);
    assert!(message.contains("campaigns.csv"), "{message}");
}
