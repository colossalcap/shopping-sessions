//! Reads the Parquet output back with the independent `parquet` crate.

use std::fs::{self, File};
use std::path::Path;

use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::{Field, Row};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UserDay {
    pub user: String,
    pub day: i32,
    pub sessions: i32,
    pub events: i32,
    pub revenue_cents: i64,
    pub top_category: Option<String>,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CampaignDay {
    pub campaign: String,
    pub channel: String,
    pub day: i32,
    pub sessions: i32,
    pub purchasing_sessions: i32,
    pub revenue_cents: i64,
    pub assisted_sessions: i32,
}

/// Both output tables. Row order is not part of the contract, so rows are sorted for comparison.
#[derive(Debug, PartialEq, Eq)]
pub struct Tables {
    pub users: Vec<UserDay>,
    pub campaigns: Vec<CampaignDay>,
}

impl Tables {
    pub fn sorted(mut users: Vec<UserDay>, mut campaigns: Vec<CampaignDay>) -> Self {
        users.sort();
        campaigns.sort();
        Self { users, campaigns }
    }

    pub fn read(output: &Path) -> Self {
        let users = read_table(&output.join("user_daily"), |row| UserDay {
            user: string(&row, 0).unwrap(),
            day: int(&row, 1),
            sessions: int(&row, 2),
            events: int(&row, 3),
            revenue_cents: long(&row, 4),
            top_category: string(&row, 5),
        });
        let campaigns = read_table(&output.join("campaign_daily"), |row| CampaignDay {
            campaign: string(&row, 0).unwrap(),
            channel: string(&row, 1).unwrap(),
            day: int(&row, 2),
            sessions: int(&row, 3),
            purchasing_sessions: int(&row, 4),
            revenue_cents: long(&row, 5),
            assisted_sessions: int(&row, 6),
        });
        Self::sorted(users, campaigns)
    }
}

fn read_table<T>(dir: &Path, convert: impl Fn(Row) -> T) -> Vec<T> {
    let mut rows = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let file = File::open(entry.unwrap().path()).unwrap();
        let reader =
            SerializedFileReader::new(file).expect("output is not a readable Parquet file");
        rows.extend(reader.get_row_iter(None).unwrap().map(|row| convert(row.unwrap())));
    }
    rows
}

fn field(row: &Row, index: usize) -> &Field {
    row.get_column_iter().nth(index).unwrap().1
}

fn string(row: &Row, index: usize) -> Option<String> {
    match field(row, index) {
        Field::Str(s) => Some(s.clone()),
        Field::Null => None,
        other => panic!("column {index} is not a string: {other:?}"),
    }
}

fn int(row: &Row, index: usize) -> i32 {
    match field(row, index) {
        Field::Int(v) | Field::Date(v) => *v,
        other => panic!("column {index} is not a 32-bit integer or date: {other:?}"),
    }
}

fn long(row: &Row, index: usize) -> i64 {
    match field(row, index) {
        Field::Long(v) => *v,
        other => panic!("column {index} is not a 64-bit integer: {other:?}"),
    }
}
