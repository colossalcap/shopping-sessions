//! Builds small, deliberately messy datasets on disk.
//!
//! Everything is drawn from tiny pools (a few people, a few campaigns, times on a coarse grid), so
//! duplicates, ties and exact boundary cases turn up in every run instead of once in a million rows.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

pub const MINUTE: i64 = 60_000;
pub const DAY: i64 = 86_400_000;
/// 2026-10-01T00:00:00Z
pub const WINDOW_START: i64 = 1_790_812_800_000;

/// A dataset directory that is deleted when dropped.
pub struct Dataset {
    root: PathBuf,
}

impl Dataset {
    /// An empty but valid dataset: headers only, a 14-day window, three products and two campaigns.
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("shopping-sessions-{}-{id}", std::process::id()));
        for dir in ["events", "clicks", "links"] {
            fs::create_dir_all(root.join("data").join(dir)).unwrap();
        }
        let ds = Self { root };
        ds.window("2026-10-01T00:00:00Z", "2026-10-15T00:00:00Z");
        ds.products(&["p1,shoes", "p2,hats", "p3,bags"]);
        ds.campaigns(&["c_1,search", "c_2,social"]);
        ds
    }

    pub fn data(&self) -> PathBuf {
        self.root.join("data")
    }

    pub fn output(&self) -> PathBuf {
        self.root.join("output")
    }

    pub fn window(&self, start: &str, end: &str) {
        let json = format!("{{\"window_start\": \"{start}\", \"window_end\": \"{end}\"}}\n");
        fs::write(self.data().join("manifest.json"), json).unwrap();
    }

    pub fn products<S: AsRef<str>>(&self, rows: &[S]) {
        write_csv(&self.data().join("products.csv"), "product_id,category", rows);
    }

    pub fn campaigns<S: AsRef<str>>(&self, rows: &[S]) {
        write_csv(&self.data().join("campaigns.csv"), "campaign_id,channel", rows);
    }

    /// Rows are spread over three files, as the real input is.
    pub fn events<S: AsRef<str>>(&self, rows: &[S]) {
        let header = "event_id,user_id,ts,ingest_ts,event_type,product_id,price_cents";
        self.write_parts("events", header, rows);
    }

    pub fn clicks<S: AsRef<str>>(&self, rows: &[S]) {
        self.write_parts("clicks", "click_id,user_id,campaign_id,ts", rows);
    }

    pub fn links<S: AsRef<str>>(&self, rows: &[S]) {
        self.write_parts("links", "user_id_a,user_id_b", rows);
    }

    fn write_parts<S: AsRef<str>>(&self, dir: &str, header: &str, rows: &[S]) {
        for (i, part) in rows.chunks(rows.len().div_ceil(3).max(1)).enumerate() {
            write_csv(&self.data().join(dir).join(format!("part-{i}.csv")), header, part);
        }
    }
}

impl Drop for Dataset {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn write_csv<S: AsRef<str>>(path: &Path, header: &str, rows: &[S]) {
    let mut text = format!("{header}\n");
    for row in rows {
        text.push_str(row.as_ref());
        text.push('\n');
    }
    // Input files may or may not end in a newline.
    if rows.len() % 2 == 1 {
        text.pop();
    }
    fs::write(path, text).unwrap();
}

/// SplitMix64: small, seedable and good enough for test data.
pub struct Rng(pub u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len() as u64) as usize]
    }
}

/// `YYYY-MM-DDTHH:MM:SS` for the months the tests use.
pub fn civil(ms: i64) -> String {
    let days = (ms - WINDOW_START).div_euclid(DAY);
    let secs = (ms - WINDOW_START).rem_euclid(DAY) / 1000;
    let (month, day) = match days {
        ..0 => (9, 31 + days),
        0..31 => (10, 1 + days),
        _ => (11, days - 30),
    };
    format!("2026-{month:02}-{day:02}T{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60)
}

fn quote(rng: &mut Rng, field: &str) -> String {
    if rng.one_in(5) { format!("\"{field}\"") } else { field.to_string() }
}

/// One of the three accepted formats. Sub-second times only exist in the epoch format.
fn timestamp(rng: &mut Rng, ms: i64) -> String {
    match rng.below(3) {
        0 if ms % 1000 == 0 => format!("{}Z", civil(ms)),
        1 if ms % 1000 == 0 => {
            let (sign, shift) = if rng.one_in(2) { ('+', 330) } else { ('-', -240) };
            let offset = i64::abs(shift);
            format!("{}{sign}{:02}:{:02}", civil(ms + shift * MINUTE), offset / 60, offset % 60)
        }
        _ => ms.to_string(),
    }
}

/// IDs of every storage class: packed inline, long hex, long text and non-ASCII.
fn user(rng: &mut Rng) -> String {
    let n = rng.below(40);
    match n % 4 {
        0 => format!("u{n}"),
        1 => format!("u{:032x}", (n as u128 + 1) * 0x1234_5678_9abc_def0_1357_9bdf),
        2 => format!("user-with-a-long-name-{n}"),
        _ => format!("ü{n}"),
    }
}

fn long_or_short(prefix: &str, n: u64) -> String {
    if n.is_multiple_of(3) { format!("{prefix}{n:032x}") } else { format!("{prefix}{n}") }
}

/// A random dataset. `subsecond_ingest` adds ingest times with milliseconds, which the compact
/// dedup path cannot represent, so the run has to take the fallback path.
pub fn random(seed: u64, num_events: u64, subsecond_ingest: bool) -> Dataset {
    let mut rng = Rng(seed);
    let ds = Dataset::new();
    ds.products(&[
        "p1,shoes",
        "p2,hats",
        "p3,bags",
        "p4,hats",
        "sku-long-product,\"shoes\"",
        "p007,bags",
    ]);
    ds.campaigns(&[
        "c_1,search",
        "c_2,social",
        "c_3,email",
        "spring-sale-2026,search",
        "\"c_9\",social",
    ]);

    let mut links = Vec::new();
    for _ in 0..18 {
        let (a, b) = (user(&mut rng), user(&mut rng));
        links.push(format!("{},{}", quote(&mut rng, &a), quote(&mut rng, &b)));
    }
    links.extend(["u1,", ",u2", "u1,u2,u3", "u4"].map(String::from));
    ds.links(&links);

    let mut events = Vec::new();
    for i in 0..num_events {
        // Ten-minute steps make exact 30-minute gaps common; 1 ms nudges land just past them.
        let mut ts = WINDOW_START - DAY + rng.below(16 * 144) as i64 * 10 * MINUTE;
        if rng.one_in(6) {
            ts += [-1, 1][rng.below(2) as usize];
        }
        let id = long_or_short("e", i);
        // Later copies of an event may disagree with the first; only the earliest ingested counts.
        let copies = if rng.one_in(6) { 1 + rng.below(3) as i64 } else { 1 };
        let first_copy = rng.below(3) as i64;
        for copy in 0..copies {
            let order = (copy + first_copy) % copies;
            let late = if rng.one_in(10) { DAY } else { 0 };
            let mut ingest = ts.div_euclid(1000) * 1000 + late + order * 1000;
            if subsecond_ingest && rng.one_in(4) {
                ingest += 1 + rng.below(999) as i64;
            }
            let kind =
                rng.pick(&["view", "view", "cart", "purchase", "purchase", "Purchase", "refund"]);
            let price = rng.pick(&["100", "100", "250", "10000000", "10000001", "0", "", "12x"]);
            let product =
                rng.pick(&["p1", "p2", "p3", "p4", "p99", "p007", "p7", "sku-long-product", ""]);
            let who = if rng.one_in(50) { String::new() } else { user(&mut rng) };
            let when = if rng.one_in(50) {
                "2026-02-30T00:00:00Z".into()
            } else {
                timestamp(&mut rng, ts)
            };
            let ingested =
                if subsecond_ingest { ingest.to_string() } else { timestamp(&mut rng, ingest) };
            let fields = [&id, &who, &when, &ingested, kind, product, price];
            events.push(fields.map(|f| quote(&mut rng, f)).join(","));
        }
        if rng.one_in(40) {
            let junk = [
                "",
                "a,b,c",
                ",,,,,,",
                "e1,u1,x\"y,1,view,p1,",
                "a,b,c,d,e,f,g,h",
                "\"e1,u1,1,1,view,p1,",
            ];
            events.push(rng.pick(&junk).to_string());
        }
    }
    ds.events(&events);

    let mut clicks = Vec::new();
    for i in 0..num_events / 4 {
        let ts = WINDOW_START - 8 * DAY + rng.below(23 * 144) as i64 * 10 * MINUTE;
        let campaign = rng.pick(&["c_1", "c_2", "c_3", "c_9", "spring-sale-2026", "c_404", ""]);
        let fields = [&long_or_short("k", i), &user(&mut rng), campaign, &timestamp(&mut rng, ts)];
        clicks.push(fields.map(|f| quote(&mut rng, f)).join(","));
    }
    ds.clicks(&clicks);
    ds
}
