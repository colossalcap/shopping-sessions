//! Joins linked user IDs into people. A person is named after the smallest ID in the group.
//!
//! IDs are replaced by their rank in byte order, so that "smallest ID" becomes "smallest number".
//! Threads can then merge groups at the same time and still reach the same answer.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

use crate::Config;
use crate::input::ChunkedCsv;
use crate::key::Key;
use crate::parallel::{SharedBuf, prefetch, run_workers, share};
use crate::tables::KeyMap;

const MAPS: usize = 8;
const FILTER_BITS: usize = 1 << 24;

/// Maps user IDs to people. Most IDs stand for themselves, and a bitmap answers for nearly all of
/// those without touching the maps.
pub struct Links {
    /// One bit per hash value, set if some ID with that hash belongs to a different ID's person.
    filter: Vec<u64>,
    /// Person by user ID, split by the top bits of the hash.
    maps: Vec<KeyMap<Key>>,
}

impl Links {
    /// Reads the pairs of linked IDs in `dir`.
    pub fn load(dir: &Path, config: &Config) -> io::Result<Self> {
        let pairs = read_pairs(dir, config)?;
        if pairs.is_empty() {
            return Ok(Self { filter: vec![0], maps: Vec::new() });
        }
        let (ids, ranks) = rank(&pairs, config.threads);
        let parents = join_groups(ids.len(), &ranks, config.threads);
        Ok(Self::build(&ids, &parents, config.threads))
    }

    /// Records every ID whose person has a different name.
    fn build(ids: &[Key], parents: &[AtomicU32], threads: usize) -> Self {
        let workers = workers_for(ids.len(), 4096, threads);
        let found = run_workers(workers, |worker| {
            let mut filter = vec![0u64; FILTER_BITS / 64];
            let mut renamed: Vec<Vec<(Key, Key)>> = vec![Vec::new(); MAPS];
            for i in share(ids.len(), workers, worker) {
                let person = find_root(parents, i as u32) as usize;
                if person != i {
                    let hash = ids[i].hash64();
                    let word = filter_word(&filter, hash);
                    filter[word] |= 1 << (hash % 64);
                    renamed[map_index(hash)].push((ids[i], ids[person]));
                }
            }
            (filter, renamed)
        });
        let maps = run_workers(MAPS, |map| {
            let entries = || found.iter().flat_map(|(_, renamed)| &renamed[map]);
            let mut people = KeyMap::new(entries().count());
            entries().for_each(|&(user, person)| people.insert(user, person));
            people
        });
        let mut filters = found.into_iter().map(|(filter, _)| filter);
        let mut filter = filters.next().unwrap();
        for other in filters {
            filter.iter_mut().zip(other).for_each(|(word, bits)| *word |= bits);
        }
        Self { filter, maps }
    }

    pub fn resolver(&self) -> Resolver<'_> {
        Resolver { links: self, recent: [(Key::EMPTY, Key::EMPTY); 1024] }
    }

    /// Whether a user might belong to a person with a different name.
    #[inline(always)]
    fn may_be_renamed(&self, hash: u64) -> bool {
        self.filter[filter_word(&self.filter, hash)] >> (hash % 64) & 1 != 0
    }
}

#[inline(always)]
fn filter_word(filter: &[u64], hash: u64) -> usize {
    (hash / 64) as usize & (filter.len() - 1)
}

#[inline(always)]
fn map_index(hash: u64) -> usize {
    (hash >> 61) as usize
}

/// Looks up people for one worker, remembering recent answers.
pub struct Resolver<'a> {
    links: &'a Links,
    recent: [(Key, Key); 1024],
}

impl Resolver<'_> {
    /// Fetches memory for later rows in two steps: first the filter word, then, once that has
    /// arrived, the map slot if the filter says there is one. `user(n)` is the user `n` rows ahead.
    #[inline(always)]
    pub fn prefetch(&self, user: impl Fn(usize) -> Option<Key>) {
        if let Some(user) = user(32) {
            prefetch(&self.links.filter[filter_word(&self.links.filter, user.hash64())]);
        }
        if let Some(user) = user(16) {
            let hash = user.hash64();
            if self.links.may_be_renamed(hash) {
                self.links.maps[map_index(hash)].prefetch(user);
            }
        }
    }

    #[inline(always)]
    pub fn resolve(&mut self, user: Key) -> Key {
        let hash = user.hash64();
        if !self.links.may_be_renamed(hash) {
            return user;
        }
        let recent = &mut self.recent[(hash >> 54) as usize];
        if recent.0 != user {
            *recent = (user, self.links.maps[map_index(hash)].get(user).unwrap_or(user));
        }
        recent.1
    }
}

/// Threads worth using for `items` pieces of work.
fn workers_for(items: usize, items_per_worker: usize, threads: usize) -> usize {
    threads.min(items / items_per_worker).max(1)
}

fn read_pairs(dir: &Path, config: &Config) -> io::Result<Vec<[Key; 2]>> {
    let csv = ChunkedCsv::open(dir, config.chunk_bytes)?;
    let pairs = run_workers(config.threads, |_| {
        let (mut pairs, mut buf) = (Vec::new(), Vec::new());
        while csv.next_chunk(&mut buf, |[a, b]| {
            if !a.is_empty() && !b.is_empty() && a != b {
                pairs.push([Key::from_bytes(a), Key::from_bytes(b)]);
            }
        }) {}
        pairs
    });
    Ok(pairs.concat())
}

/// An ID and where it appeared: pair `position / 2`, side `position % 2`.
#[derive(Clone, Copy, Default)]
struct Mention {
    id: Key,
    position: u32,
}

/// Returns the distinct IDs in byte order, and the index into them of every ID mentioned.
fn rank(pairs: &[[Key; 2]], threads: usize) -> (Vec<Key>, Vec<u32>) {
    let ids = pairs.as_flattened().iter().zip(0u32..);
    let mentions = ids.map(|(&id, position)| Mention { id, position }).collect();
    let mentions = sort_by_key(mentions, threads);

    let n = mentions.len();
    let workers = workers_for(n, 16 * 1024, threads);
    let is_new = |i: usize| i == 0 || mentions[i].id != mentions[i - 1].id;
    let counts = run_workers(workers, |w| share(n, workers, w).filter(|&i| is_new(i)).count());

    let distinct = SharedBuf::new(vec![Key::EMPTY; counts.iter().sum()]);
    let ranks = SharedBuf::new(vec![0u32; n]);
    run_workers(workers, |worker| {
        let mut next = counts[..worker].iter().sum::<usize>();
        for i in share(n, workers, worker) {
            // SAFETY: each worker writes its own run of `distinct`, and positions are unique.
            unsafe {
                if is_new(i) {
                    distinct.write(next, mentions[i].id);
                    next += 1;
                }
                ranks.write(mentions[i].position as usize, next as u32 - 1);
            }
        }
    });
    order_by_bytes(distinct.into_inner(), ranks.into_inner())
}

/// Parallel least-significant-digit radix sort on the 64-bit key value.
fn sort_by_key(mut mentions: Vec<Mention>, threads: usize) -> Vec<Mention> {
    let n = mentions.len();
    let workers = workers_for(n, 16 * 1024, threads);
    if workers == 1 {
        mentions.sort_unstable_by_key(|m| m.id.0);
        return mentions;
    }
    let mut spare = vec![Mention::default(); n];
    for shift in (0..64).step_by(8) {
        let digit = |m: &Mention| (m.id.0 >> shift) as usize & 0xFF;
        let mut offsets = run_workers(workers, |worker| {
            let mut counts = [0usize; 256];
            mentions[share(n, workers, worker)].iter().for_each(|m| counts[digit(m)] += 1);
            counts
        });
        // Turn the counts into the position where each worker writes its first entry per digit.
        let mut next = 0;
        let mut digits_in_use = 0;
        for value in 0..256 {
            let before = next;
            for counts in &mut offsets {
                next += std::mem::replace(&mut counts[value], next);
            }
            digits_in_use += (next > before) as usize;
        }
        if digits_in_use == 1 {
            continue;
        }
        let sorted = SharedBuf::new(spare);
        run_workers(workers, |worker| {
            let mut next = offsets[worker];
            for m in &mentions[share(n, workers, worker)] {
                // SAFETY: the offsets give every entry its own position.
                unsafe { sorted.write(next[digit(m)], *m) };
                next[digit(m)] += 1;
            }
        });
        spare = std::mem::replace(&mut mentions, sorted.into_inner());
    }
    mentions
}

/// Key order equals byte order only for inline keys, which come first. Sorts the interned keys by
/// their bytes, merges the two parts and updates the ranks to match.
fn order_by_bytes(ids: Vec<Key>, mut ranks: Vec<u32>) -> (Vec<Key>, Vec<u32>) {
    let (inline, interned) = ids.split_at(ids.partition_point(|id| id.is_inline()));
    if interned.is_empty() {
        return (ids, ranks);
    }
    // Keep the first eight bytes next to each key, so that sorting rarely has to follow pointers.
    let with_prefix = |(id, rank): (&Key, u32)| (id.prefix(), *id, rank);
    let compare =
        |a: &(u64, Key, u32), b: &(u64, Key, u32)| a.0.cmp(&b.0).then_with(|| a.1.cmp_bytes(b.1));
    let mut interned: Vec<_> =
        interned.iter().zip(inline.len() as u32..).map(with_prefix).collect();
    interned.sort_unstable_by(compare);

    let mut inline = inline.iter().zip(0..).map(with_prefix).peekable();
    let mut interned = interned.into_iter().peekable();
    let mut new_rank = vec![0u32; ids.len()];
    let mut ordered = Vec::with_capacity(ids.len());
    while let Some((_, id, old_rank)) = match (inline.peek(), interned.peek()) {
        (Some(a), Some(b)) if compare(a, b).is_gt() => interned.next(),
        (Some(_), _) => inline.next(),
        (None, _) => interned.next(),
    } {
        new_rank[old_rank as usize] = ordered.len() as u32;
        ordered.push(id);
    }
    ranks.iter_mut().for_each(|rank| *rank = new_rank[*rank as usize]);
    (ordered, ranks)
}

/// Concurrent union-find over ranks. Returns a parent for every ID; roots are their own parent.
///
/// A root is only ever attached to a smaller root, so parents only decrease and no cycle can form.
/// When a full pass finds nothing left to join, each group's root is its smallest rank, whatever
/// order the threads ran in.
fn join_groups(ids: usize, ranks: &[u32], threads: usize) -> Vec<AtomicU32> {
    let parents: Vec<AtomicU32> = (0..ids as u32).map(AtomicU32::new).collect();
    let (pairs, _) = ranks.as_chunks::<2>();
    let workers = workers_for(pairs.len(), 4096, threads);
    let pass = |worker| {
        let mut joined = false;
        for &[a, b] in &pairs[share(pairs.len(), workers, worker)] {
            let (a, b) = (find_root(&parents, a), find_root(&parents, b));
            if a != b {
                joined = true;
                // Failure means another thread attached the larger root first. The next pass will
                // look at this pair again.
                let (smaller, larger) = (a.min(b), a.max(b));
                let _ = parents[larger as usize].compare_exchange(
                    larger,
                    smaller,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
        }
        joined
    };
    while run_workers(workers, pass).contains(&true) {}
    parents
}

/// Follows parents to the root, pointing nodes at their grandparent on the way.
#[inline(always)]
fn find_root(parents: &[AtomicU32], mut node: u32) -> u32 {
    loop {
        let parent = parents[node as usize].load(Ordering::Relaxed);
        let grandparent = parents[parent as usize].load(Ordering::Relaxed);
        if parent == grandparent {
            return parent;
        }
        let _ = parents[node as usize].compare_exchange(
            parent,
            grandparent,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        node = grandparent;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn id(n: usize) -> String {
        match n % 3 {
            0 => format!("u{n}"),
            1 => format!("u{n:032x}"),
            _ => format!("ü-{n}"),
        }
    }

    /// Checks groups against a simple repeated-relabelling version, with enough pairs to use the
    /// parallel paths.
    #[test]
    fn groups_match_a_simple_implementation() {
        let mut seed = 1u64;
        let mut random = |n: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) as usize % n
        };
        for (users, pairs) in [(10, 5), (300, 150), (90_000, 60_000)] {
            let pairs: Vec<[String; 2]> =
                (0..pairs).map(|_| [id(random(users)), id(random(users))]).collect();
            let keys: Vec<[Key; 2]> =
                pairs.iter().map(|p| [0, 1].map(|i| Key::from_bytes(p[i].as_bytes()))).collect();
            let (ids, ranks) = rank(&keys, 4);
            let parents = join_groups(ids.len(), &ranks, 4);
            let links = Links::build(&ids, &parents, 4);

            let mut expected: BTreeMap<&str, &str> =
                pairs.iter().flatten().map(|id| (&id[..], &id[..])).collect();
            loop {
                let mut changed = false;
                for [a, b] in &pairs {
                    let person = expected[&a[..]].min(expected[&b[..]]);
                    changed |= expected.insert(a, person) != Some(person);
                    changed |= expected.insert(b, person) != Some(person);
                }
                if !changed {
                    break;
                }
            }
            let mut resolver = links.resolver();
            for (user, person) in expected {
                let found = resolver.resolve(Key::from_bytes(user.as_bytes()));
                assert_eq!(found, Key::from_bytes(person.as_bytes()), "{user}");
            }
            let stranger = Key::from_bytes(b"stranger");
            assert_eq!(resolver.resolve(stranger), stranger);
        }
    }
}
