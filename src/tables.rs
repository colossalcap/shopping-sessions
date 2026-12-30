//! Open-addressing hash tables with linear probing, tuned for the hot loops.

use crate::key::Key;
use crate::parallel::prefetch;

/// A map from non-empty keys to small values. It never grows: `new` takes the final size.
pub struct KeyMap<V> {
    entries: Vec<(Key, V)>,
    len: usize,
}

impl<V: Copy + Default> KeyMap<V> {
    pub fn new(expected: usize) -> Self {
        let slots = (expected * 2).max(16).next_power_of_two();
        Self { entries: vec![(Key::EMPTY, V::default()); slots], len: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    fn slot(&self, hash: u64) -> usize {
        hash as usize & (self.entries.len() - 1)
    }

    pub fn insert(&mut self, key: Key, value: V) {
        let mut i = self.slot(key.hash64());
        while self.entries[i].0 != Key::EMPTY && self.entries[i].0 != key {
            i = (i + 1) & (self.entries.len() - 1);
        }
        self.len += (self.entries[i].0 == Key::EMPTY) as usize;
        self.entries[i] = (key, value);
    }

    #[inline(always)]
    pub fn get(&self, key: Key) -> Option<V> {
        let mut i = self.slot(key.hash64());
        loop {
            let (found, value) = self.entries[i];
            if found == key {
                return Some(value);
            }
            if found == Key::EMPTY {
                return None;
            }
            i = (i + 1) & (self.entries.len() - 1);
        }
    }

    #[inline(always)]
    pub fn prefetch(&self, key: Key) {
        prefetch(&self.entries[self.slot(key.hash64())]);
    }
}

/// Numbers the distinct keys it is given 0, 1, 2 and so on. Clearing it is free, so one table serves
/// many shards.
pub struct Numbering {
    slots: Vec<(Key, u32)>,
    /// A slot is in use only if its stamp equals `epoch`.
    stamps: Vec<u16>,
    epoch: u16,
    mask: usize,
    pub keys: Vec<Key>,
}

impl Numbering {
    pub fn new() -> Self {
        Self { slots: Vec::new(), stamps: Vec::new(), epoch: 0, mask: 0, keys: Vec::new() }
    }

    pub fn clear(&mut self, expected: usize) {
        let slots = (expected * 2).max(1024).next_power_of_two();
        if slots > self.slots.len() {
            self.slots.resize(slots, (Key::EMPTY, 0));
            self.stamps.resize(slots, 0);
        }
        self.mask = slots - 1;
        self.keys.clear();
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.stamps.fill(0);
            self.epoch = 1;
        }
    }

    /// The slot that holds `key`, or the empty slot where it belongs.
    #[inline(always)]
    fn slot(&self, key: Key) -> usize {
        let mut i = key.hash64() as usize & self.mask;
        while self.stamps[i] == self.epoch && self.slots[i].0 != key {
            i = (i + 1) & self.mask;
        }
        i
    }

    #[inline(always)]
    pub fn get(&self, key: Key) -> Option<u32> {
        let i = self.slot(key);
        (self.stamps[i] == self.epoch).then(|| self.slots[i].1)
    }

    #[inline(always)]
    pub fn get_or_add(&mut self, key: Key) -> u32 {
        let i = self.slot(key);
        if self.stamps[i] != self.epoch {
            let number = self.keys.len() as u32;
            self.stamps[i] = self.epoch;
            self.slots[i] = (key, number);
            self.keys.push(key);
            if self.keys.len() * 2 > self.mask {
                self.grow();
            }
            return number;
        }
        self.slots[i].1
    }

    #[cold]
    fn grow(&mut self) {
        let slots = (self.mask + 1) * 2;
        self.mask = slots - 1;
        self.slots = vec![(Key::EMPTY, 0); slots];
        self.stamps = vec![0; slots];
        for number in 0..self.keys.len() {
            let i = self.slot(self.keys[number]);
            self.stamps[i] = self.epoch;
            self.slots[i] = (self.keys[number], number as u32);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbering_survives_growth_and_reuse() {
        let mut numbering = Numbering::new();
        for round in 1..4u64 {
            numbering.clear(10);
            for pass in 0..2 {
                for i in 0..5_000u64 {
                    assert_eq!(numbering.get_or_add(Key(i * round + 1)), i as u32, "pass {pass}");
                }
            }
            assert_eq!(numbering.get(Key(5_000 * round + 1)), None);
            assert_eq!(numbering.keys.len(), 5_000);
        }
    }
}
