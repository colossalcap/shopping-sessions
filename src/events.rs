//! Shopping events: parsing, deduplication and grouping by person.

use std::io;
use std::path::Path;

use crate::Config;
use crate::catalog::{Products, Window};
use crate::dedup::{self, CompactTicket, Event, IdArena, Ticket, WideTicket};
use crate::input::ChunkedCsv;
use crate::intern::HexUser;
use crate::key::Key;
use crate::links::Links;
use crate::parallel::{Queue, Scatter, Sharded, run_workers};
use crate::sessions::{self, PersonEvent};
use crate::timestamp::{self, DAY_MS};

/// Typical size of a CSV row, used to reserve memory.
const ROW_BYTES: usize = 56;

/// When an event happened and what was bought, in 64 bits. Sorts by time.
///
/// The high half is the time from [`Window::encode_event`]. The low half is zero, or for a purchase
/// the category plus one (8 bits) and the price in cents (24 bits).
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct EventData(u64);

impl EventData {
    #[inline(always)]
    fn new(time: u32, purchase: u32) -> Self {
        Self((time as u64) << 32 | purchase as u64)
    }

    #[inline(always)]
    fn purchase(category: u16, cents: u32) -> u32 {
        (category as u32 + 1) << 24 | cents
    }

    #[inline(always)]
    pub fn time(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// Category and price in cents.
    #[inline(always)]
    pub fn as_purchase(self) -> Option<(usize, i64)> {
        let purchase = self.0 as u32;
        (purchase != 0).then(|| ((purchase >> 24) as usize - 1, (purchase & 0xFF_FFFF) as i64))
    }
}

/// Reads all events and cancels duplicates. Returns one array per worker.
pub fn load(
    dir: &Path,
    config: &Config,
    window: &Window,
    products: &Products,
) -> io::Result<Vec<Vec<Event>>> {
    if let Some(events) = load_with::<CompactTicket, 4>(dir, config, window, products)? {
        return Ok(events);
    }
    // Rare: ingest times with milliseconds, very long event IDs, or more than 16 workers.
    let events = load_with::<WideTicket, 2>(dir, config, window, products)?;
    Ok(events.expect("wide tickets can represent every event"))
}

/// None if some event does not fit in a ticket of type `T`. `GROUP` is the number of tickets to
/// scatter at a time.
fn load_with<T: Ticket, const GROUP: usize>(
    dir: &Path,
    config: &Config,
    window: &Window,
    products: &Products,
) -> io::Result<Option<Vec<Vec<Event>>>> {
    let csv = ChunkedCsv::open(dir, config.chunk_bytes)?;
    let rows_per_worker = csv.total_bytes() / ROW_BYTES / config.threads;
    // At least 32 KiB per shard, which the allocator serves from huge pages.
    let shard_capacity = (rows_per_worker / dedup::SHARDS).max(2048);

    let workers = run_workers(config.threads, |worker| {
        let mut tickets: Scatter<T, GROUP> = Scatter::new(dedup::SHARDS, shard_capacity);
        // Room to spare, because a fast worker reads more than its share and regrowing copies it all.
        let mut events: Vec<Event> = Vec::with_capacity((rows_per_worker / 2 * 3).max(1024));
        let mut ids = IdArena::new(worker, rows_per_worker.max(4096) / 7 * 36);
        let mut pending = PendingUsers::default();
        let mut times = timestamp::Parser::new();
        let mut buf = Vec::new();
        let mut fits = true;

        while fits
            && csv.next_chunk(&mut buf, |[id, user, ts, ingest_ts, kind, product, price]| {
                if !fits || id.is_empty() {
                    return;
                }
                let Some(ingest_ts) = times.parse(ingest_ts) else { return };
                let mut index = T::NO_EVENT;
                if !user.is_empty()
                    && !product.is_empty()
                    && let Some(purchase) = parse_purchase(kind, product, price, products)
                    && let Some(ts) = times.parse(ts)
                    && let Some(time) = window.encode_event(ts)
                    && ingest_ts - ts <= DAY_MS
                {
                    index = events.len() as u32;
                    let data = EventData::new(time, purchase);
                    if let Some(user) = HexUser::parse(user) {
                        events.push(Event::new(Key::EMPTY, data));
                        pending.push(index, user, |i, key| events[i].set_user(key));
                    } else {
                        events.push(Event::new(Key::from_bytes(user), data));
                    }
                }
                match T::new(id, ingest_ts, index, &mut ids) {
                    Some(ticket) => tickets.push(dedup::shard_of(&ticket), ticket),
                    None => fits = false,
                }
            })
        {}
        pending.finish(|i, key| events[i].set_user(key));
        (fits, tickets.finish(), events, ids)
    });

    let (mut tickets, mut events, mut ids) = (Vec::new(), Vec::new(), Vec::new());
    for (fits, t, e, i) in workers {
        if !fits {
            return Ok(None);
        }
        tickets.push(t);
        events.push(e);
        ids.push(i);
    }
    dedup::cancel_duplicates(Sharded::new(tickets), &events, &ids, config.threads);
    Ok(Some(events))
}

/// The purchase half of [`EventData`], which is zero for views and carts. None for an unknown event
/// type or a purchase without a valid price.
#[inline(always)]
fn parse_purchase(kind: &[u8], product: &[u8], price: &[u8], products: &Products) -> Option<u32> {
    match kind {
        b"view" | b"cart" => Some(0),
        b"purchase" => {
            let cents = parse_price(price)?;
            Some(EventData::purchase(products.category(product), cents))
        }
        _ => None,
    }
}

/// A price from 1 to 10,000,000 cents, in digits only.
fn parse_price(s: &[u8]) -> Option<u32> {
    let mut cents = 0;
    for &b in s {
        if !b.is_ascii_digit() || cents > 10_000_000 {
            return None;
        }
        cents = cents * 10 + (b - b'0') as u32;
    }
    (1..=10_000_000).contains(&cents).then_some(cents)
}

/// Long user IDs whose table slots are being fetched. Looking each one up a few rows later means the
/// cache miss overlaps with parsing instead of stalling it.
#[derive(Default)]
pub struct PendingUsers {
    ring: [(u32, HexUser); 16],
    pushed: usize,
}

impl PendingUsers {
    /// Queues the user of row `index`. Once the ring is full, that finishes the oldest entry.
    #[inline(always)]
    pub fn push(&mut self, index: u32, user: HexUser, set: impl FnOnce(usize, Key)) {
        let slot = &mut self.ring[self.pushed % 16];
        if self.pushed >= 16 {
            set(slot.0 as usize, slot.1.key());
        }
        *slot = (index, user);
        self.pushed += 1;
    }

    pub fn finish(&mut self, mut set: impl FnMut(usize, Key)) {
        for (index, user) in &self.ring[..self.pushed.min(16)] {
            set(*index as usize, user.key());
        }
        self.pushed = 0;
    }
}

/// Replaces users by people and scatters the events to person shards.
pub fn by_person(events: Vec<Vec<Event>>, links: &Links, threads: usize) -> Sharded<PersonEvent> {
    let total: usize = events.iter().map(Vec::len).sum();
    let blocks: Vec<&[Event]> = events.iter().flat_map(|e| e.chunks(1 << 16)).collect();
    let queue = Queue::new(blocks.len());
    Sharded::new(run_workers(threads, |_| {
        let capacity = (total / threads / sessions::SHARDS).max(64);
        let mut out: Scatter<PersonEvent, 4> = Scatter::new(sessions::SHARDS, capacity);
        let mut people = links.resolver();
        while let Some(block) = queue.pop().map(|i| blocks[i]) {
            for (i, event) in block.iter().enumerate() {
                people.prefetch(|ahead| block.get(i + ahead).map(Event::user));
                let user = event.user();
                if user != Key::EMPTY {
                    let person = people.resolve(user);
                    out.push(sessions::shard_of(person), PersonEvent { person, event: event.data });
                }
            }
        }
        out.finish()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prices() {
        for (text, expected) in [
            ("1", Some(1)),
            ("0010", Some(10)),
            ("10000000", Some(10_000_000)),
            ("10000001", None),
            ("99999999999999999999", None),
            ("0", None),
            ("", None),
            ("-1", None),
            ("1.5", None),
        ] {
            assert_eq!(parse_price(text.as_bytes()), expected, "{text}");
        }
    }

    #[test]
    fn event_data_round_trips_at_its_limits() {
        let purchase = EventData::new(u32::MAX - 1, EventData::purchase(254, 10_000_000));
        assert_eq!(purchase.time(), u32::MAX - 1);
        assert_eq!(purchase.as_purchase(), Some((254, 10_000_000)));
        assert_eq!(EventData::new(5, 0).as_purchase(), None);
    }

    #[test]
    fn pending_users_are_each_set_once() {
        let id = |i: u32| format!("u{i:032x}");
        let mut keys = vec![Key::EMPTY; 100];
        let mut pending = PendingUsers::default();
        for i in 0..100 {
            let user = HexUser::parse(id(i).as_bytes()).unwrap();
            pending.push(i, user, |i, key| keys[i] = key);
        }
        pending.finish(|i, key| keys[i] = key);
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(key.interned_bytes(), id(i as u32).as_bytes());
        }
    }
}
