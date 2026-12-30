//! Lock-free interning for IDs that do not fit inside a [`Key`].
//!
//! Interned bytes are never freed: keys point straight at them for the life of the process.

use std::cell::{RefCell, UnsafeCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock};

use crate::key::{Key, mix};
use crate::parallel::prefetch;

const SHARDS: usize = 256;

// ---------------------------------------------------------------------------
// Byte storage
// ---------------------------------------------------------------------------

/// Bump allocator owned by one thread. Blocks are leaked on purpose.
struct ByteArena {
    free: &'static mut [u8],
}

impl ByteArena {
    const BLOCK: usize = 256 * 1024;

    fn store(&mut self, s: &[u8]) -> &'static [u8] {
        if self.free.len() < s.len() {
            self.free = Vec::leak(vec![0; Self::BLOCK.max(s.len())]);
        }
        let (stored, rest) = std::mem::take(&mut self.free).split_at_mut(s.len());
        self.free = rest;
        stored.copy_from_slice(s);
        stored
    }
}

thread_local! {
    static ARENA: RefCell<ByteArena> = const { RefCell::new(ByteArena { free: &mut [] }) };
    static RECENT: RefCell<[(u64, Key); RECENT_SLOTS]> =
        const { RefCell::new([(0, Key::EMPTY); RECENT_SLOTS]) };
}

const RECENT_SLOTS: usize = 4096;

fn store(s: &[u8]) -> &'static [u8] {
    ARENA.with(|arena| arena.borrow_mut().store(s))
}

/// Stores `s` without looking for an earlier copy, so equal IDs get different keys.
#[inline(always)]
pub fn store_copy(s: &[u8]) -> Key {
    Key::for_interned(store(s), 0).unwrap_or_else(|| intern_text(s))
}

/// The canonical key for an ID that cannot be packed inline.
#[inline(always)]
pub fn intern(s: &[u8]) -> Key {
    match HexUser::parse(s) {
        Some(user) => user.key(),
        None => intern_text(s),
    }
}

// ---------------------------------------------------------------------------
// IDs of any shape
// ---------------------------------------------------------------------------

fn intern_text(s: &[u8]) -> Key {
    static TABLES: LazyLock<Vec<TextTable>> =
        LazyLock::new(|| (0..SHARDS).map(|_| TextTable::new()).collect());

    let hash = hash_bytes(s);
    RECENT.with(|recent| {
        let entry = &mut recent.borrow_mut()[(hash >> 24) as usize & (RECENT_SLOTS - 1)];
        if entry.0 != hash || entry.1 == Key::EMPTY || entry.1.interned_bytes() != s {
            let shard = (hash >> 56) as usize;
            let table = &TABLES[shard];
            let key = table.find(s, hash).or_else(|| table.insert(s, hash));
            *entry = (hash, key.unwrap_or_else(|| table.overflow(s, hash, shard)));
        }
        entry.1
    })
}

/// One shard of the general interner: a fixed-size open-addressing table of keys. Once it is three
/// quarters full it closes, and new IDs go to a growable table behind a lock.
#[repr(align(64))]
struct TextTable {
    slots: Vec<AtomicU64>,
    claimed: AtomicUsize,
    inserting: AtomicUsize,
    closed: AtomicBool,
}

impl TextTable {
    const SLOTS: usize = 1 << 13;
    const LIMIT: usize = Self::SLOTS * 3 / 4;

    fn new() -> Self {
        Self {
            slots: (0..Self::SLOTS).map(|_| AtomicU64::new(0)).collect(),
            claimed: AtomicUsize::new(0),
            inserting: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }

    #[inline(always)]
    fn find(&self, s: &[u8], hash: u64) -> Option<Key> {
        let mut pos = hash as usize;
        loop {
            let key = Key(self.slots[pos % Self::SLOTS].load(Ordering::Acquire));
            if key == Key::EMPTY {
                return None;
            }
            if key.is_interned_copy_of(s, hash) {
                return Some(key);
            }
            pos += 1;
        }
    }

    /// None means the table is closed. `inserting` lets `overflow` wait for inserts that started
    /// before that, so the two tables can never hold different keys for the same ID.
    fn insert(&self, s: &[u8], hash: u64) -> Option<Key> {
        self.inserting.fetch_add(1, Ordering::SeqCst);
        let key = self.insert_if_open(s, hash);
        self.inserting.fetch_sub(1, Ordering::Release);
        key
    }

    fn insert_if_open(&self, s: &[u8], hash: u64) -> Option<Key> {
        if self.closed.load(Ordering::SeqCst) {
            return None;
        }
        let key = (self.claimed.fetch_add(1, Ordering::Relaxed) < Self::LIMIT)
            .then(|| Key::for_interned(store(s), hash))
            .flatten();
        let Some(key) = key else {
            self.closed.store(true, Ordering::SeqCst);
            return None;
        };
        let mut pos = hash as usize;
        loop {
            let slot = &self.slots[pos % Self::SLOTS];
            match slot.compare_exchange(0, key.0, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some(key),
                // Another thread may have stored the same ID first.
                Err(other) if Key(other).is_interned_copy_of(s, hash) => return Some(Key(other)),
                Err(_) => pos += 1,
            }
        }
    }

    #[cold]
    fn overflow(&self, s: &[u8], hash: u64, shard: usize) -> Key {
        while self.inserting.load(Ordering::SeqCst) != 0 {
            std::hint::spin_loop();
        }
        self.find(s, hash).unwrap_or_else(|| OVERFLOW[shard].lock().unwrap().intern(s, hash, shard))
    }
}

static OVERFLOW: [Mutex<OverflowTable>; SHARDS] =
    [const { Mutex::new(OverflowTable { keys: None, oversized: Vec::new() }) }; SHARDS];

struct OverflowTable {
    keys: Option<HashMap<&'static [u8], Key>>,
    oversized: Vec<&'static [u8]>,
}

impl OverflowTable {
    fn intern(&mut self, s: &[u8], hash: u64, shard: usize) -> Key {
        let keys = self.keys.get_or_insert_default();
        if let Some(&key) = keys.get(s) {
            return key;
        }
        let stored = store(s);
        let key = Key::for_interned(stored, hash).unwrap_or_else(|| {
            self.oversized.push(stored);
            Key::for_oversized(shard, self.oversized.len() as u32 - 1)
        });
        keys.insert(stored, key);
        key
    }
}

/// The bytes behind a key made by [`Key::for_oversized`].
#[cold]
pub fn oversized(shard: usize, index: u32) -> &'static [u8] {
    OVERFLOW[shard].lock().unwrap().oversized[index as usize]
}

/// Fast, deterministic byte hash. Both the high and low bits are usable.
#[inline]
pub fn hash_bytes(s: &[u8]) -> u64 {
    let step =
        |h: u64, word: u64| (h.rotate_left(5) ^ word).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    let (words, mut rest) = s.as_chunks::<8>();
    let mut h = 0xcbf2_9ce4_8422_2325 ^ s.len() as u64;
    for word in words {
        h = step(h, u64::from_le_bytes(*word));
    }
    if let Some((word, tail)) = rest.split_first_chunk::<4>() {
        h = step(h, u32::from_le_bytes(*word) as u64);
        rest = tail;
    }
    if let Some((word, tail)) = rest.split_first_chunk::<2>() {
        h = step(h, u16::from_le_bytes(*word) as u64);
        rest = tail;
    }
    if let [byte] = rest {
        h = step(h, *byte as u64);
    }
    mix(h)
}

// ---------------------------------------------------------------------------
// Long user IDs: `u` followed by 32 lowercase hex digits
// ---------------------------------------------------------------------------

/// A long user ID packed losslessly into 128 bits. Looking one up compares two words held in the
/// table slot instead of hashing 33 bytes and following a pointer.
#[derive(Clone, Copy, Default)]
pub struct HexUser {
    hi: u64,
    lo: u64,
    hash: u64,
}

impl HexUser {
    /// Parses the ID and prefetches its table slot, or returns None for any other shape.
    #[inline(always)]
    pub fn parse(s: &[u8]) -> Option<Self> {
        let digits: &[u8; 32] = s.strip_prefix(b"u")?.try_into().ok()?;
        let (hi, lo) = parse_hex32(digits)?;
        let hash = (hi ^ lo.rotate_left(29)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let table = HexTable::at(0);
        prefetch(&table.slots[table.home(hash)]);
        Some(Self { hi, lo, hash })
    }

    /// The canonical key for this ID.
    #[inline(always)]
    pub fn key(&self) -> Key {
        HexTable::at(0).get_or_insert(self).unwrap_or_else(|| self.key_from_larger_tables())
    }

    #[cold]
    #[inline(never)]
    fn key_from_larger_tables(&self) -> Key {
        (1..HexTable::CHAIN)
            .find_map(|level| HexTable::at(level).get_or_insert(self))
            .unwrap_or_else(|| intern_text(&self.text()))
    }

    fn text(&self) -> [u8; 33] {
        format!("u{:016x}{:016x}", self.hi, self.lo).into_bytes().try_into().unwrap()
    }
}

/// Long user IDs live in a short chain of tables, each four times the size of the one before. An ID
/// may only be stored within `WINDOW` slots of its home slot. Slots are never freed, so once that
/// window is full of other IDs it stays full, and every thread moves on to the next table. That
/// keeps one key per ID without a lock, however many distinct IDs there are.
struct HexTable {
    slots: Vec<HexSlot>,
    log2: u32,
}

#[repr(align(32))]
struct HexSlot {
    /// EMPTY, BUSY while `id` is being written, else the key.
    key: AtomicU64,
    id: UnsafeCell<(u64, u64)>,
}

// SAFETY: `id` is written only by the thread that moved `key` from EMPTY to BUSY, and read only
// after an acquire load has seen the finished key.
unsafe impl Sync for HexSlot {}

static FIRST_HEX_TABLE_LOG2: AtomicU32 = AtomicU32::new(16);

/// Sizes the first long-ID table before parsing starts. The generated datasets hold about one
/// distinct long user ID per 10 KB of CSV, which keeps that table under 40% full.
pub fn expect_input_bytes(bytes: u64) {
    let slots = (bytes / 4_000).max(1 << 16).next_power_of_two();
    FIRST_HEX_TABLE_LOG2.store(slots.trailing_zeros().min(26), Ordering::Relaxed);
}

impl HexTable {
    const CHAIN: usize = 4;
    const WINDOW: usize = 32;
    const EMPTY: u64 = 0;
    const BUSY: u64 = 1;

    fn new(log2: u32) -> Self {
        let layout = std::alloc::Layout::array::<HexSlot>(1 << log2).unwrap();
        // SAFETY: all-zero bytes are a valid array of empty slots. Asking for zeroed memory leaves
        // the pages untouched until they are used.
        let slots = unsafe {
            let ptr = std::alloc::alloc_zeroed(layout) as *mut HexSlot;
            if ptr.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            Vec::from_raw_parts(ptr, 1 << log2, 1 << log2)
        };
        Self { slots, log2 }
    }

    /// The table at position `level` of the chain, created on first use.
    #[inline(always)]
    fn at(level: usize) -> &'static Self {
        static TABLES: [OnceLock<HexTable>; HexTable::CHAIN] =
            [const { OnceLock::new() }; HexTable::CHAIN];
        TABLES[level].get_or_init(|| {
            Self::new(FIRST_HEX_TABLE_LOG2.load(Ordering::Relaxed) + 2 * level as u32)
        })
    }

    #[inline(always)]
    fn home(&self, hash: u64) -> usize {
        (hash >> (64 - self.log2)) as usize
    }

    /// None when the ID's window is full of other IDs.
    #[inline(always)]
    fn get_or_insert(&self, user: &HexUser) -> Option<Key> {
        let home = self.home(user.hash);
        for step in 0..Self::WINDOW {
            let slot = &self.slots[(home + step) & (self.slots.len() - 1)];
            let mut key = slot.key.load(Ordering::Acquire);
            if key == Self::EMPTY {
                let claim = slot.key.compare_exchange(
                    Self::EMPTY,
                    Self::BUSY,
                    Ordering::Acquire,
                    Ordering::Acquire,
                );
                match claim {
                    Ok(_) => return Some(slot.fill(user)),
                    Err(actual) => key = actual,
                }
            }
            while key == Self::BUSY {
                std::hint::spin_loop();
                key = slot.key.load(Ordering::Acquire);
            }
            // SAFETY: the slot is finished, see `HexSlot`.
            if unsafe { *slot.id.get() } == (user.hi, user.lo) {
                return Some(Key(key));
            }
        }
        None
    }
}

impl HexSlot {
    /// Finishes a slot that this thread has marked BUSY.
    fn fill(&self, user: &HexUser) -> Key {
        let text = user.text();
        let key =
            Key::for_interned(store(&text), hash_bytes(&text)).expect("33 bytes fit in a key");
        // SAFETY: this thread owns the slot until it stores the key.
        unsafe { *self.id.get() = (user.hi, user.lo) };
        self.key.store(key.0, Ordering::Release);
        key
    }
}

/// Parses 32 lowercase hex digits. None unless every byte is `[0-9a-f]`.
#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
#[inline(always)]
fn parse_hex32(s: &[u8; 32]) -> Option<(u64, u64)> {
    use core::arch::x86_64::*;
    unsafe {
        let v = _mm256_loadu_si256(s.as_ptr() as *const __m256i);
        let digit = _mm256_sub_epi8(v, _mm256_set1_epi8(b'0' as i8));
        let is_digit = _mm256_cmpeq_epi8(_mm256_min_epu8(digit, _mm256_set1_epi8(9)), digit);
        let letter = _mm256_sub_epi8(v, _mm256_set1_epi8(b'a' as i8));
        let is_letter = _mm256_cmpeq_epi8(_mm256_min_epu8(letter, _mm256_set1_epi8(5)), letter);
        if _mm256_movemask_epi8(_mm256_or_si256(is_digit, is_letter)) != -1 {
            return None;
        }
        let nibbles =
            _mm256_blendv_epi8(_mm256_add_epi8(letter, _mm256_set1_epi8(10)), digit, is_digit);
        // Join nibble pairs into 16-bit lanes, then pack those to bytes.
        let pairs = _mm256_maddubs_epi16(nibbles, _mm256_set1_epi16(0x0110));
        let packed = _mm256_packus_epi16(pairs, pairs);
        let hi = _mm256_extract_epi64(packed, 0) as u64;
        let lo = _mm256_extract_epi64(packed, 2) as u64;
        Some((hi.swap_bytes(), lo.swap_bytes()))
    }
}

#[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
fn parse_hex32(s: &[u8; 32]) -> Option<(u64, u64)> {
    let mut value = 0u128;
    for &b in s {
        let nibble = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            _ => return None,
        };
        value = (value << 4) | nibble as u128;
    }
    Some(((value >> 64) as u64, value as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parallel::run_workers;

    #[test]
    fn hex_user_text_round_trips() {
        let id = b"u0123456789abcdeffedcba9876543210";
        assert_eq!(&HexUser::parse(id).unwrap().text(), id);
        assert_eq!(Key::from_bytes(id).interned_bytes(), id);
    }

    #[test]
    fn only_lowercase_hex_users_take_the_hex_path() {
        for id in [
            "u0123456789abcdeffedcba987654321",
            "u0123456789ABCDEFfedcba9876543210",
            "u0123456789abcdeffedcba987654321g",
            "x0123456789abcdeffedcba9876543210",
            "u0123456789abcdeffedcba987654321/",
        ] {
            assert!(HexUser::parse(id.as_bytes()).is_none(), "{id}");
        }
    }

    #[test]
    fn a_full_hex_table_keeps_its_ids_and_refuses_new_ones() {
        let table = HexTable::new(5);
        let user = |i: u64| HexUser { hi: i, lo: 7, hash: mix(i) };
        let keys: Vec<_> = (0..32).map(|i| table.get_or_insert(&user(i)).unwrap()).collect();
        assert!(table.get_or_insert(&user(32)).is_none());
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(table.get_or_insert(&user(i as u64)), Some(*key));
        }
    }

    #[test]
    fn threads_agree_on_keys_after_the_text_tables_overflow() {
        // Enough IDs to close the shards and reach the locked table, in a different order per thread.
        let count = SHARDS * TextTable::SLOTS / 4;
        let ids: Vec<String> = (0..count).map(|i| format!("customer-number-{i}")).collect();
        let hot: Vec<&String> =
            ids.iter().filter(|id| hash_bytes(id.as_bytes()) >> 56 < 4).collect();
        let more: Vec<String> = (count..count * 60)
            .map(|i| format!("customer-number-{i}"))
            .filter(|id| hash_bytes(id.as_bytes()) >> 56 < 2)
            .take(3 * TextTable::SLOTS)
            .collect();
        let all: Vec<&String> = hot.into_iter().chain(&more).collect();
        let keys = run_workers(4, |worker| {
            let mut keys = vec![Key::EMPTY; all.len()];
            for i in 0..all.len() {
                let i = (i + worker * all.len() / 4) % all.len();
                keys[i] = Key::from_bytes(all[i].as_bytes());
            }
            keys
        });
        assert!(keys.iter().all(|k| *k == keys[0]));
        assert!(all.iter().zip(&keys[0]).all(|(id, key)| key.interned_bytes() == id.as_bytes()));
    }
}
