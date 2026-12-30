//! Splits each person's events into sessions, credits them to campaigns and writes the user table.

use std::cmp::Reverse;
use std::io;
use std::path::Path;

use crate::catalog::{ATTRIBUTION_MS, Campaigns, Products, Window};
use crate::clicks::PersonClick;
use crate::events::EventData;
use crate::key::Key;
use crate::parallel::{Queue, Sharded, run_workers};
use crate::parquet::{UserDailyWriter, UserDay};
use crate::tables::Numbering;

pub const SHARDS: usize = 256;

/// A longer pause than this starts a new session.
const SESSION_GAP_MS: u32 = 30 * 60 * 1000;

#[inline(always)]
pub fn shard_of(person: Key) -> usize {
    (person.hash64() >> (64 - SHARDS.trailing_zeros())) as usize
}

#[derive(Clone, Copy, Default)]
pub struct PersonEvent {
    pub person: Key,
    pub event: EventData,
}

#[derive(Clone, Copy, Default)]
pub struct Click {
    pub time: u32,
    pub campaign: u32,
    /// Only for comparing bytes: see [`Key::from_bytes_unordered`].
    pub id: Key,
}

/// Totals for one campaign on one day.
#[derive(Clone, Copy, Default)]
pub struct CampaignTotals {
    pub sessions: i32,
    pub purchasing_sessions: i32,
    pub revenue_cents: i64,
    pub assisted_sessions: i32,
}

/// Writes the user table and returns the campaign totals, `window.num_days()` per campaign.
pub fn process(
    mut events: Sharded<PersonEvent>,
    clicks: Sharded<PersonClick>,
    window: &Window,
    products: &Products,
    campaigns: &Campaigns,
    output: &Path,
    threads: usize,
) -> io::Result<Vec<CampaignTotals>> {
    // Largest shard first, so that no worker is left with a big one at the end.
    let lens = events.shard_lens();
    let mut order: Vec<usize> = (0..SHARDS).collect();
    order.sort_by_key(|&shard| Reverse(lens[shard]));
    let queue = Queue::new(SHARDS);

    let workers = run_workers(threads, |worker| -> io::Result<_> {
        let mut people = Numbering::new();
        let mut person_events: Grouped<EventData> = Grouped::default();
        let mut person_clicks: Grouped<Click> = Grouped::default();
        let mut report = Report {
            window,
            campaigns: CampaignReport::new(campaigns, window.num_days()),
            day: DayTotals::new(products.categories.len()),
            writer: UserDailyWriter::new(output, worker, &products.categories),
        };
        while let Some(shard) = queue.pop().map(|i| order[i]) {
            // SAFETY: the queue hands each shard to one worker.
            let (events, clicks): (Vec<_>, Vec<_>) =
                unsafe { (events.take(shard).collect(), clicks.take(shard).collect()) };

            // Most people have several events, so start small. The table grows when needed.
            people.clear(lens[shard] / 8);
            person_events.fill(&events, |e| Some(people.get_or_add(e.person)), |e| e.event);
            // Clicks of people without events cannot affect any session.
            person_clicks.fill(&clicks, |c| people.get(c.person), |c| c.click);

            for (i, &person) in people.keys.iter().enumerate() {
                report.add_person(person, person_events.group(i), person_clicks.group(i))?;
            }
        }
        report.writer.finish()?;
        Ok(report.campaigns.totals)
    });

    let mut totals = vec![CampaignTotals::default(); campaigns.list.len() * window.num_days()];
    for worker in workers {
        for (total, part) in totals.iter_mut().zip(worker?) {
            total.sessions += part.sessions;
            total.purchasing_sessions += part.purchasing_sessions;
            total.revenue_cents += part.revenue_cents;
            total.assisted_sessions += part.assisted_sessions;
        }
    }
    Ok(totals)
}

/// Values grouped by a small number with a counting sort. Keeps its buffers between shards.
#[derive(Default)]
struct Grouped<T> {
    /// Group of each input row, or `SKIPPED`.
    groups: Vec<u32>,
    /// Where each group starts in `values`. While filling, where its next value goes.
    starts: Vec<u32>,
    values: Vec<T>,
}

const SKIPPED: u32 = u32::MAX;

impl<T: Copy + Default> Grouped<T> {
    /// Rows for which `group` returns None are left out.
    fn fill<R>(
        &mut self,
        rows: &[Vec<R>],
        mut group: impl FnMut(&R) -> Option<u32>,
        value: impl Fn(&R) -> T,
    ) {
        self.groups.clear();
        self.starts.clear();
        // `starts[g + 2]` counts group `g`, which leaves room for the two shifts below.
        for row in rows.iter().flatten() {
            let group = group(row).unwrap_or(SKIPPED);
            self.groups.push(group);
            if group != SKIPPED {
                if self.starts.len() < group as usize + 3 {
                    self.starts.resize(group as usize + 3, 0);
                }
                self.starts[group as usize + 2] += 1;
            }
        }
        for i in 1..self.starts.len() {
            self.starts[i] += self.starts[i - 1];
        }
        self.values.resize(self.starts.last().map_or(0, |&n| n as usize), T::default());
        for (row, &group) in rows.iter().flatten().zip(&self.groups) {
            if group != SKIPPED {
                let next = &mut self.starts[group as usize + 1];
                self.values[*next as usize] = value(row);
                *next += 1;
            }
        }
    }

    fn group(&mut self, group: usize) -> &mut [T] {
        match self.starts.get(group..group + 2) {
            Some(&[start, end]) => &mut self.values[start as usize..end as usize],
            _ => &mut [],
        }
    }
}

/// Everything one worker accumulates.
struct Report<'a> {
    window: &'a Window,
    campaigns: CampaignReport,
    day: DayTotals,
    writer: UserDailyWriter<'a>,
}

impl Report<'_> {
    fn add_person(
        &mut self,
        person: Key,
        events: &mut [EventData],
        clicks: &mut [Click],
    ) -> io::Result<()> {
        events.sort_unstable();
        // The credited click is the latest one, and among equals the one with the smallest ID. Put
        // it last.
        clicks.sort_unstable_by(|a, b| a.time.cmp(&b.time).then_with(|| b.id.cmp_bytes(a.id)));
        self.campaigns.start_person();

        let mut current_day = None;
        let mut rest = &events[..];
        while let Some(first) = rest.first() {
            // A session belongs to the day it starts on.
            let start = first.time();
            let day = self.window.day(start);
            if current_day != Some(day)
                && let Some(finished) = current_day.replace(day)
            {
                self.writer.push(self.day.finish(person, finished))?;
            }

            let mut len = 0;
            let mut last = start;
            let mut revenue = None;
            for event in rest {
                if event.time() - last > SESSION_GAP_MS {
                    break;
                }
                last = event.time();
                len += 1;
                if let Some((category, cents)) = event.as_purchase() {
                    *revenue.get_or_insert(0) += cents;
                    self.day.add_purchase(category, cents);
                }
            }
            rest = &rest[len..];

            self.day.sessions += 1;
            self.day.events += len as i32;
            let day_index = (day - self.window.first_day()) as usize;
            self.campaigns.add_session(start, day_index, revenue, clicks);
        }
        if let Some(finished) = current_day {
            self.writer.push(self.day.finish(person, finished))?;
        }
        Ok(())
    }
}

/// Totals for one person on one day.
struct DayTotals {
    sessions: i32,
    events: i32,
    revenue_by_category: Vec<i64>,
    /// The categories with revenue.
    categories: Vec<usize>,
}

impl DayTotals {
    fn new(categories: usize) -> Self {
        Self {
            sessions: 0,
            events: 0,
            revenue_by_category: vec![0; categories],
            categories: Vec::new(),
        }
    }

    #[inline(always)]
    fn add_purchase(&mut self, category: usize, cents: i64) {
        let revenue = &mut self.revenue_by_category[category];
        if *revenue == 0 {
            self.categories.push(category);
        }
        *revenue += cents;
    }

    /// Returns the totals and clears them for the next day.
    fn finish(&mut self, person: Key, day: i32) -> UserDay {
        let mut revenue_cents = 0;
        let mut top: Option<(i64, Reverse<usize>)> = None;
        for category in self.categories.drain(..) {
            let revenue = std::mem::take(&mut self.revenue_by_category[category]);
            revenue_cents += revenue;
            // Category numbers follow byte order, so ties go to the first name.
            top = top.max(Some((revenue, Reverse(category))));
        }
        UserDay {
            person,
            day,
            sessions: std::mem::take(&mut self.sessions),
            events: std::mem::take(&mut self.events),
            revenue_cents,
            top_category: top.map(|(_, Reverse(category))| category),
        }
    }
}

/// Credits sessions to campaigns.
///
/// A person's sessions arrive in time order, so the clicks that count for a session form a window
/// that only moves forward. Keeping a click count per campaign makes the cost of a session depend on
/// the number of campaigns in the window, not on the number of clicks.
struct CampaignReport {
    num_days: usize,
    organic: usize,
    /// `num_days` entries per campaign.
    totals: Vec<CampaignTotals>,
    /// The clicks in the window are `clicks[window]`.
    window: std::ops::Range<usize>,
    clicks_in_window: Vec<u32>,
    /// The campaigns with at least one click in the window, in any order.
    active: Vec<u32>,
    /// Position of each active campaign in `active`.
    position: Vec<u32>,
}

impl CampaignReport {
    fn new(campaigns: &Campaigns, num_days: usize) -> Self {
        let count = campaigns.list.len();
        Self {
            num_days,
            organic: campaigns.organic(),
            totals: vec![CampaignTotals::default(); count * num_days],
            window: 0..0,
            clicks_in_window: vec![0; count],
            active: Vec::new(),
            position: vec![0; count],
        }
    }

    fn start_person(&mut self) {
        self.window = 0..0;
        for campaign in self.active.drain(..) {
            self.clicks_in_window[campaign as usize] = 0;
        }
    }

    /// `revenue` is None for a session without purchases. `clicks` are the person's, in time order.
    #[inline(always)]
    fn add_session(&mut self, start: u32, day: usize, revenue: Option<i64>, clicks: &[Click]) {
        while let Some(click) = clicks.get(self.window.end)
            && click.time <= start
        {
            self.click_enters(click.campaign);
            self.window.end += 1;
        }
        while !self.window.is_empty() && clicks[self.window.start].time < start - ATTRIBUTION_MS {
            self.click_leaves(clicks[self.window.start].campaign);
            self.window.start += 1;
        }

        let latest = clicks[self.window.clone()].last();
        let credited = latest.map_or(self.organic, |click| click.campaign as usize);
        let totals = &mut self.totals[credited * self.num_days + day];
        totals.sessions += 1;
        if let Some(cents) = revenue {
            totals.purchasing_sessions += 1;
            totals.revenue_cents += cents;
        }
        for &campaign in &self.active {
            self.totals[campaign as usize * self.num_days + day].assisted_sessions += 1;
        }
    }

    #[inline(always)]
    fn click_enters(&mut self, campaign: u32) {
        let clicks = &mut self.clicks_in_window[campaign as usize];
        *clicks += 1;
        if *clicks == 1 {
            self.position[campaign as usize] = self.active.len() as u32;
            self.active.push(campaign);
        }
    }

    #[inline(always)]
    fn click_leaves(&mut self, campaign: u32) {
        let clicks = &mut self.clicks_in_window[campaign as usize];
        *clicks -= 1;
        if *clicks == 0 {
            let position = self.position[campaign as usize];
            self.active.swap_remove(position as usize);
            if let Some(&moved) = self.active.get(position as usize) {
                self.position[moved as usize] = position;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouped_keeps_order_and_skips_rows() {
        let mut grouped = Grouped::default();
        // The second round checks that nothing is left over from the first.
        for limit in [100, 40] {
            let rows = [(0..limit / 2).collect::<Vec<u32>>(), (limit / 2..limit).collect()];
            grouped.fill(&rows, |&n| (n % 5 != 4).then_some(n % 5), |&n| n);
            for group in 0..4 {
                assert!(grouped.group(group).iter().copied().eq((group as u32..limit).step_by(5)));
            }
            assert!(grouped.group(4).is_empty() && grouped.group(9).is_empty());
        }
    }
}
