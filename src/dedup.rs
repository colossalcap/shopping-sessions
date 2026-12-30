//! Deduplication: of all copies of an event, only the earliest ingested one counts.
//!
//! Parsing writes each valid event once, into its worker's array, and never moves it again. What gets
//! sorted into shards is a small ticket per copy. Losing copies are then cancelled in place.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::events::EventData;
use crate::intern::hash_bytes;
use crate::key::{Key, mix, pack_inline};
use crate::parallel::{Queue, Sharded, run_workers};

pub const SHARDS: usize = 512;

/// A valid event. Its user becomes `Key::EMPTY` if the event turns out to be a duplicate.
pub struct Event {
    user: AtomicU64,
    pub data: EventData,
}

impl Event {
    pub fn new(user: Key, data: EventData) -> Self {
        Self { user: AtomicU64::new(user.0), data }
    }

    pub fn set_user(&mut self, user: Key) {
        *self.user.get_mut() = user.0;
    }

    #[inline(always)]
    pub fn user(&self) -> Key {
        Key(self.user.load(Ordering::Relaxed))
    }

    fn cancel(&self) {
        self.user.store(Key::EMPTY.0, Ordering::Relaxed);
    }
}

/// One copy of an event, as deduplication sees it. Invalid copies take part too: an invalid copy
/// that was ingested first cancels the valid ones.
pub trait Ticket: Copy + Default + Send + Sync {
    /// Marks an invalid copy, which has no entry in the event array.
    const NO_EVENT: u32 = u32::MAX;

    /// None if this kind of ticket cannot represent the copy.
    fn new(id: &[u8], ingest_ts: i64, event: u32, ids: &mut IdArena) -> Option<Self>;
    fn hash(&self) -> u64;
    fn is_same_event(&self, other: &Self, ids: &[IdArena]) -> bool;
    /// Orders the copies of an event by ingest time.
    fn ingest_order(&self) -> i64;
    /// Index into the event array of the worker that parsed the copy.
    fn event(&self) -> u32;
}

#[inline(always)]
pub fn shard_of(ticket: &impl Ticket) -> usize {
    (ticket.hash() >> (64 - SHARDS.trailing_zeros())) as usize
}

/// 16 bytes, for ingest times in whole seconds between 1970 and 2106.
///
/// The ID is stored like an inline [`Key`] if it fits. Otherwise the top bit is set, followed by a
/// 33-bit hash, the worker (4 bits) and the position of the bytes in that worker's arena, in units of
/// four bytes (26 bits). That avoids the global interner: nearly all event IDs are unique.
#[derive(Clone, Copy, Default)]
pub struct CompactTicket {
    id: u64,
    ingest_seconds: u32,
    event: u32,
}

/// The event IDs of one worker that did not fit in a ticket.
pub struct IdArena {
    worker: u64,
    bytes: Vec<u8>,
}

impl IdArena {
    pub fn new(worker: usize, capacity: usize) -> Self {
        Self { worker: worker as u64, bytes: Vec::with_capacity(capacity) }
    }

    #[cold]
    #[inline(never)]
    fn store(&mut self, id: &[u8]) -> Option<u64> {
        let len = u16::try_from(id.len()).ok()?;
        let start = self.bytes.len().next_multiple_of(4);
        if self.worker >= 1 << 4 || start >= 1 << 28 {
            return None;
        }
        self.bytes.resize(start, 0);
        self.bytes.extend_from_slice(&len.to_le_bytes());
        self.bytes.extend_from_slice(id);
        let hash = hash_bytes(id) >> 31;
        Some(LONG_ID | (hash << 30) | (self.worker << 26) | (start as u64 / 4))
    }

    fn get(ids: &[Self], id: u64) -> &[u8] {
        let bytes = &ids[(id >> 26) as usize & 0xF].bytes[(id as usize & 0x03FF_FFFF) * 4..];
        let (len, rest) = bytes.split_first_chunk().unwrap();
        &rest[..u16::from_le_bytes(*len) as usize]
    }
}

const LONG_ID: u64 = 1 << 63;

impl Ticket for CompactTicket {
    #[inline(always)]
    fn new(id: &[u8], ingest_ts: i64, event: u32, ids: &mut IdArena) -> Option<Self> {
        if ingest_ts % 1000 != 0 {
            return None;
        }
        let ingest_seconds = u32::try_from(ingest_ts / 1000).ok()?;
        let id = match pack_inline(id) {
            Some(packed) => packed,
            None => ids.store(id)?,
        };
        Some(Self { id, ingest_seconds, event })
    }

    #[inline(always)]
    fn hash(&self) -> u64 {
        if self.id & LONG_ID == 0 {
            return Key(self.id).hash64();
        }
        let hash = (self.id & !LONG_ID) >> 30;
        mix(hash ^ (hash >> 17))
    }

    #[inline(always)]
    fn is_same_event(&self, other: &Self, ids: &[IdArena]) -> bool {
        self.id == other.id
            || (self.id & other.id & LONG_ID != 0
                && self.id >> 30 == other.id >> 30
                && IdArena::get(ids, self.id) == IdArena::get(ids, other.id))
    }

    fn ingest_order(&self) -> i64 {
        self.ingest_seconds as i64
    }

    fn event(&self) -> u32 {
        self.event
    }
}

/// Represents every possible copy, but is larger and interns long event IDs globally.
#[derive(Clone, Copy, Default)]
pub struct WideTicket {
    id: Key,
    ingest_ts: i64,
    event: u32,
}

impl Ticket for WideTicket {
    fn new(id: &[u8], ingest_ts: i64, event: u32, _: &mut IdArena) -> Option<Self> {
        Some(Self { id: Key::from_bytes(id), ingest_ts, event })
    }

    fn hash(&self) -> u64 {
        self.id.hash64()
    }

    fn is_same_event(&self, other: &Self, _: &[IdArena]) -> bool {
        self.id == other.id
    }

    fn ingest_order(&self) -> i64 {
        self.ingest_ts
    }

    fn event(&self) -> u32 {
        self.event
    }
}

/// Cancels every valid event that is not the earliest ingested copy.
pub fn cancel_duplicates<T: Ticket>(
    mut tickets: Sharded<T>,
    events: &[Vec<Event>],
    ids: &[IdArena],
    threads: usize,
) {
    let lens = tickets.shard_lens();
    let queue = Queue::new(lens.len());
    run_workers(threads, |_| {
        let mut repeats = RepeatFilter::default();
        let mut table = TicketTable::default();
        while let Some(shard) = queue.pop() {
            // SAFETY: the queue hands each shard to one worker.
            let tickets: Vec<Vec<T>> = unsafe { tickets.take(shard) }.collect();
            repeats.reset(lens[shard]);
            for ticket in tickets.iter().flatten() {
                repeats.add(ticket.hash());
            }
            // Only the few tickets whose ID may have been seen twice need an exact lookup.
            let copies =
                tickets.iter().enumerate().flat_map(|(w, t)| t.iter().map(move |t| (w, *t)));
            table.reset();
            for (worker, ticket) in copies.filter(|(_, t)| repeats.may_repeat(t.hash())) {
                if let Some((worker, loser)) = table.keep_earliest(worker, ticket, ids)
                    && loser.event() != T::NO_EVENT
                {
                    events[worker][loser.event() as usize].cancel();
                }
            }
        }
    });
}

/// Two bitmaps indexed by hash. A bit in `twice` is set when at least two tickets hit it, which every
/// repeated ID does, so a clear bit proves that a ticket is unique.
#[derive(Default)]
struct RepeatFilter {
    once: Vec<u64>,
    twice: Vec<u64>,
}

impl RepeatFilter {
    fn reset(&mut self, tickets: usize) {
        let words = (tickets * 16).next_power_of_two().max(1 << 12) / 64;
        for bitmap in [&mut self.once, &mut self.twice] {
            bitmap.clear();
            bitmap.resize(words, 0);
        }
    }

    /// Word and bit for a hash. The lowest bits pick the slot in `TicketTable`, so skip some.
    #[inline(always)]
    fn position(&self, hash: u64) -> (usize, u64) {
        let bit = (hash >> 8) as usize & (self.once.len() * 64 - 1);
        (bit / 64, 1 << (bit % 64))
    }

    #[inline(always)]
    fn add(&mut self, hash: u64) {
        let (word, bit) = self.position(hash);
        self.twice[word] |= self.once[word] & bit;
        self.once[word] |= bit;
    }

    #[inline(always)]
    fn may_repeat(&self, hash: u64) -> bool {
        let (word, bit) = self.position(hash);
        self.twice[word] & bit != 0
    }
}

/// The earliest copy seen so far of each event, found through a hash table of indices.
struct TicketTable<T> {
    kept: Vec<(usize, T)>,
    /// Index into `kept` plus one, or zero.
    slots: Vec<u32>,
}

impl<T> Default for TicketTable<T> {
    fn default() -> Self {
        Self { kept: Vec::new(), slots: vec![0; 1024] }
    }
}

impl<T: Ticket> TicketTable<T> {
    fn reset(&mut self) {
        self.kept.clear();
        self.slots.fill(0);
    }

    /// Adds a copy. If the event was already there, returns the copy that was ingested later.
    fn keep_earliest(&mut self, worker: usize, ticket: T, ids: &[IdArena]) -> Option<(usize, T)> {
        let mut slot = ticket.hash() as usize & (self.slots.len() - 1);
        while self.slots[slot] != 0 {
            let kept = &mut self.kept[self.slots[slot] as usize - 1];
            if kept.1.is_same_event(&ticket, ids) {
                let is_earlier = ticket.ingest_order() < kept.1.ingest_order();
                return Some(if is_earlier {
                    std::mem::replace(kept, (worker, ticket))
                } else {
                    (worker, ticket)
                });
            }
            slot = (slot + 1) & (self.slots.len() - 1);
        }
        self.kept.push((worker, ticket));
        self.slots[slot] = self.kept.len() as u32;
        if self.kept.len() * 2 > self.slots.len() {
            self.grow();
        }
        None
    }

    #[cold]
    fn grow(&mut self) {
        let len = self.slots.len() * 2;
        self.slots.clear();
        self.slots.resize(len, 0);
        for (i, (_, ticket)) in self.kept.iter().enumerate() {
            let mut slot = ticket.hash() as usize & (len - 1);
            while self.slots[slot] != 0 {
                slot = (slot + 1) & (len - 1);
            }
            self.slots[slot] = i as u32 + 1;
        }
    }
}
