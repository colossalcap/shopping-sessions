//! A second, deliberately simple implementation of the rules: one thread, standard collections, no
//! tricks. The optimised pipeline has to produce exactly the same rows.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::Path;

use crate::dataset::{DAY, MINUTE};
use crate::output::{CampaignDay, Tables, UserDay};

struct Event {
    ingest: i64,
    /// `None` when the row is invalid. Invalid copies still win or lose deduplication.
    valid: Option<ValidEvent>,
}

struct ValidEvent {
    user: String,
    ts: i64,
    /// Category and price, for purchases.
    purchase: Option<(String, i64)>,
}

struct Session {
    start: i64,
    events: i32,
    purchases: Vec<(String, i64)>,
}

pub fn run(data: &Path) -> Tables {
    let manifest = fs::read_to_string(data.join("manifest.json")).unwrap();
    let manifest: Vec<&str> = manifest.split('"').collect();
    let (start, end) = (parse_ts(manifest[3]).unwrap(), parse_ts(manifest[7]).unwrap());

    let categories: HashMap<String, String> = read_rows(&data.join("products.csv"))
        .into_iter()
        .map(|[id, category]| (id, category))
        .collect();
    let channels: HashMap<String, String> = read_rows(&data.join("campaigns.csv"))
        .into_iter()
        .map(|[id, channel]| (id, channel))
        .collect();
    let people = link_people(&data.join("links"));
    let person = |user: &str| people.get(user).cloned().unwrap_or_else(|| user.to_string());

    // Keep the earliest ingested copy of each event.
    let mut events: HashMap<String, Event> = HashMap::new();
    for [id, user, ts, ingest, kind, product, price] in read_dir(&data.join("events")) {
        let Some(ingest) = parse_ts(&ingest).filter(|_| !id.is_empty()) else { continue };
        if events.get(&id).is_some_and(|kept| kept.ingest <= ingest) {
            continue;
        }
        let price = price.parse::<i64>().ok().filter(|p| (1..=10_000_000).contains(p));
        let purchase = match kind.as_str() {
            "view" | "cart" => Some(None),
            "purchase" => price
                .map(|p| Some((categories.get(&product).cloned().unwrap_or("unknown".into()), p))),
            _ => None,
        };
        let ts = parse_ts(&ts).filter(|&ts| ts >= start && ts < end && ingest - ts <= DAY);
        let valid = match (purchase, ts) {
            (Some(purchase), Some(ts)) if !user.is_empty() && !product.is_empty() => {
                Some(ValidEvent { user, ts, purchase })
            }
            _ => None,
        };
        events.insert(id, Event { ingest, valid });
    }

    let mut by_person: BTreeMap<String, Vec<ValidEvent>> = BTreeMap::new();
    for event in events.into_values().filter_map(|e| e.valid) {
        by_person.entry(person(&event.user)).or_default().push(event);
    }

    let mut clicks: HashMap<String, Vec<(i64, String, String)>> = HashMap::new();
    for [id, user, campaign, ts] in read_dir(&data.join("clicks")) {
        let Some(ts) = parse_ts(&ts).filter(|&ts| ts < end) else { continue };
        if !id.is_empty() && !user.is_empty() && channels.contains_key(&campaign) {
            clicks.entry(person(&user)).or_default().push((ts, id, campaign));
        }
    }

    let mut users = Vec::new();
    let mut campaigns: BTreeMap<(String, i32), CampaignDay> = BTreeMap::new();
    for (person, mut events) in by_person {
        events.sort_by_key(|e| e.ts);
        let mut days: BTreeMap<i32, Vec<Session>> = BTreeMap::new();
        for session in split_sessions(events) {
            let day = session.start.div_euclid(DAY) as i32;
            let window = session.start - 7 * DAY..=session.start;
            let recent: Vec<_> = clicks
                .get(&person)
                .into_iter()
                .flatten()
                .filter(|c| window.contains(&c.0))
                .collect();
            // Latest click wins; the smallest click ID breaks ties.
            let credited = recent.iter().max_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
            let credited = credited.map_or("organic", |c| &c.2);
            let mut cell = |campaign: &str, update: &dyn Fn(&mut CampaignDay)| {
                let channel = channels.get(campaign).map_or("organic", String::as_str);
                update(campaigns.entry((campaign.to_string(), day)).or_insert_with(|| {
                    CampaignDay {
                        campaign: campaign.to_string(),
                        channel: channel.to_string(),
                        day,
                        sessions: 0,
                        purchasing_sessions: 0,
                        revenue_cents: 0,
                        assisted_sessions: 0,
                    }
                }))
            };
            cell(credited, &|c| {
                c.sessions += 1;
                c.purchasing_sessions += !session.purchases.is_empty() as i32;
                c.revenue_cents += session.purchases.iter().map(|p| p.1).sum::<i64>();
            });
            for campaign in recent.iter().map(|c| &c.2).collect::<BTreeSet<_>>() {
                cell(campaign, &|c| c.assisted_sessions += 1);
            }
            days.entry(day).or_default().push(session);
        }
        for (day, sessions) in days {
            let mut revenue: BTreeMap<&str, i64> = BTreeMap::new();
            for (category, price) in sessions.iter().flat_map(|s| &s.purchases) {
                *revenue.entry(category).or_default() += price;
            }
            // Highest revenue wins; the alphabetically first category breaks ties.
            let top = revenue.iter().max_by(|a, b| a.1.cmp(b.1).then(b.0.cmp(a.0)));
            users.push(UserDay {
                user: person.clone(),
                day,
                sessions: sessions.len() as i32,
                events: sessions.iter().map(|s| s.events).sum(),
                revenue_cents: revenue.values().sum(),
                top_category: top.map(|t| t.0.to_string()),
            });
        }
    }
    Tables::sorted(users, campaigns.into_values().collect())
}

fn split_sessions(events: Vec<ValidEvent>) -> Vec<Session> {
    let mut sessions: Vec<Session> = Vec::new();
    let mut last = i64::MIN;
    for event in events {
        if sessions.is_empty() || event.ts - last > 30 * MINUTE {
            sessions.push(Session { start: event.ts, events: 0, purchases: Vec::new() });
        }
        let session = sessions.last_mut().unwrap();
        session.events += 1;
        session.purchases.extend(event.purchase);
        last = event.ts;
    }
    sessions
}

/// Maps every linked user ID to the smallest ID in its connected group.
fn link_people(dir: &Path) -> HashMap<String, String> {
    let mut group: HashMap<String, BTreeSet<String>> = HashMap::new();
    for [a, b] in read_dir(dir) {
        if a.is_empty() || b.is_empty() || a == b {
            continue;
        }
        let mut merged = group.get(&a).cloned().unwrap_or_default();
        merged.extend(group.get(&b).cloned().unwrap_or_default());
        merged.extend([a, b]);
        for member in &merged {
            group.insert(member.clone(), merged.clone());
        }
    }
    group.into_iter().map(|(id, members)| (id, members.first().unwrap().clone())).collect()
}

fn read_dir<const N: usize>(dir: &Path) -> Vec<[String; N]> {
    fs::read_dir(dir).unwrap().flat_map(|entry| read_rows(&entry.unwrap().path())).collect()
}

/// Rows with exactly `N` fields. A field is either quote-free or wrapped in one pair of quotes.
fn read_rows<const N: usize>(path: &Path) -> Vec<[String; N]> {
    let text = fs::read_to_string(path).unwrap();
    let row = |line: &str| {
        let fields: Option<Vec<String>> = line
            .split(',')
            .map(|f| f.strip_prefix('"').and_then(|f| f.strip_suffix('"')).unwrap_or(f))
            .map(|f| (!f.contains('"')).then(|| f.to_string()))
            .collect();
        fields?.try_into().ok()
    };
    text.lines().skip(1).filter_map(row).collect()
}

/// `YYYY-MM-DDTHH:MM:SS` followed by `Z` or `+HH:MM`, or milliseconds since the epoch.
fn parse_ts(s: &str) -> Option<i64> {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        return s.parse().ok();
    }
    let (civil, zone) = s.split_at_checked(19)?;
    let shape: String = civil.chars().map(|c| if c.is_ascii_digit() { '0' } else { c }).collect();
    if shape != "0000-00-00T00:00:00" {
        return None;
    }
    let n = |range: std::ops::Range<usize>| civil[range].parse::<i64>().unwrap();
    let (year, month, day) = (n(0..4), n(5..7), n(8..10));
    let (hour, minute, second) = (n(11..13), n(14..16), n(17..19));
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let lengths = [31, 28 + leap as i64, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&month) || !(1..=lengths[month as usize - 1]).contains(&day) {
        return None;
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let leap_days = |y: i64| y / 4 - y / 100 + y / 400;
    let days = (year - 1970) * 365 + leap_days(year - 1) - leap_days(1969)
        + lengths[..month as usize - 1].iter().sum::<i64>()
        + day
        - 1;
    let utc = days * DAY + ((hour * 60 + minute) * 60 + second) * 1000;
    if zone == "Z" {
        return Some(utc);
    }
    let offset = zone.get(1..3)?.parse::<i64>().ok()? * 60 + zone.get(4..6)?.parse::<i64>().ok()?;
    match zone.as_bytes()[0] {
        b'+' => Some(utc - offset * MINUTE),
        b'-' => Some(utc + offset * MINUTE),
        _ => None,
    }
}
