//! The small input files: the manifest, products and campaigns.

use std::io;
use std::path::Path;

use crate::csv;
use crate::input::{invalid, read_file};
use crate::key::Key;
use crate::tables::KeyMap;
use crate::timestamp::{self, DAY_MS};

/// Clicks count for this long after they happen.
pub const ATTRIBUTION_MS: u32 = 7 * DAY_MS as u32;

/// The reporting window. Times inside it, and in the seven days before it, are stored as 32-bit
/// milliseconds since `base`.
#[derive(Clone, Copy)]
pub struct Window {
    pub start: i64,
    pub end: i64,
    base: i64,
}

impl Window {
    pub fn load(path: &Path) -> io::Result<Self> {
        let json = read_file(path)?;
        let time = |name: &str| {
            json_string(&json, name)
                .and_then(timestamp::parse)
                .ok_or_else(|| invalid(path, &format!("{name} is missing or not a timestamp")))
        };
        let (start, end) = (time("window_start")?, time("window_end")?);
        let base = start - ATTRIBUTION_MS as i64;
        if end - base >= u32::MAX as i64 {
            return Err(invalid(path, "the window is longer than 42 days"));
        }
        Ok(Self { start, end, base })
    }

    /// Encodes an event time, or None if it is outside the window.
    #[inline(always)]
    pub fn encode_event(&self, ts: i64) -> Option<u32> {
        (ts >= self.start && ts < self.end).then(|| (ts - self.base) as u32)
    }

    /// Encodes a click time, or None if it cannot affect any session in the window.
    #[inline(always)]
    pub fn encode_click(&self, ts: i64) -> Option<u32> {
        (ts >= self.base && ts < self.end).then(|| (ts - self.base) as u32)
    }

    /// Days since 1970-01-01 (UTC) of an encoded time.
    #[inline(always)]
    pub fn day(&self, encoded: u32) -> i32 {
        (self.base + encoded as i64).div_euclid(DAY_MS) as i32
    }

    pub fn first_day(&self) -> i32 {
        self.start.div_euclid(DAY_MS) as i32
    }

    pub fn num_days(&self) -> usize {
        let last_day = (self.end - 1).div_euclid(DAY_MS) as i32;
        (last_day - self.first_day() + 1).max(1) as usize
    }
}

/// The value of `"name": "value"` in a flat JSON object.
fn json_string<'a>(json: &'a [u8], name: &str) -> Option<&'a [u8]> {
    let name = format!("\"{name}\"");
    let at = json.windows(name.len()).position(|w| w == name.as_bytes())?;
    let mut parts = json[at + name.len()..].splitn(3, |&b| b == b'"');
    parts.next().filter(|between| between.trim_ascii() == b":")?;
    parts.next()
}

/// Maps product or campaign IDs to small numbers. IDs of the usual form, a prefix and a number, are
/// looked up in a plain array.
struct IdIndex {
    prefix: &'static [u8],
    numbered: Vec<u16>,
    others: KeyMap<u16>,
}

impl IdIndex {
    const MISSING: u16 = u16::MAX;
    const MAX_NUMBER: usize = 1 << 17;

    fn new(prefix: &'static [u8], entries: &[(&[u8], u16)]) -> Self {
        let mut index = Self { prefix, numbered: Vec::new(), others: KeyMap::new(entries.len()) };
        // A repeated ID keeps its last entry.
        for &(id, value) in entries {
            if let Some(n) = index.number(id) {
                if n >= index.numbered.len() {
                    index.numbered.resize(n + 1, Self::MISSING);
                }
                index.numbered[n] = value;
            } else {
                index.others.insert(Key::from_bytes(id), value);
            }
        }
        index
    }

    /// The number in an ID such as `p123`. Forms with leading zeros are different IDs.
    #[inline(always)]
    fn number(&self, id: &[u8]) -> Option<usize> {
        let digits = id.strip_prefix(self.prefix)?;
        if digits.is_empty() || digits.len() > 6 || (digits[0] == b'0' && digits.len() > 1) {
            return None;
        }
        let mut n = 0;
        for d in digits.iter().map(|b| b.wrapping_sub(b'0')) {
            if d > 9 {
                return None;
            }
            n = n * 10 + d as usize;
        }
        (n < Self::MAX_NUMBER).then_some(n)
    }

    #[inline(always)]
    fn get(&self, id: &[u8]) -> Option<u16> {
        match self.number(id) {
            Some(n) => self.numbered.get(n).copied().filter(|&v| v != Self::MISSING),
            None if self.others.is_empty() => None,
            None => self.others.get(Key::from_bytes(id)),
        }
    }
}

/// Products and their categories.
pub struct Products {
    index: IdIndex,
    /// In byte order, so that comparing category numbers compares names. Includes `unknown`.
    pub categories: Vec<Vec<u8>>,
    unknown: u16,
}

impl Products {
    /// An event stores its category in one byte, with zero meaning "not a purchase".
    const MAX_CATEGORIES: usize = 254;

    pub fn load(path: &Path) -> io::Result<Self> {
        let file = read_file(path)?;
        let rows: Vec<[&[u8]; 2]> = csv::rows(&file).filter(|[id, _]| !id.is_empty()).collect();

        let mut categories: Vec<Vec<u8>> = rows.iter().map(|[_, name]| name.to_vec()).collect();
        categories.push(b"unknown".to_vec());
        categories.sort_unstable();
        categories.dedup();
        if categories.len() > Self::MAX_CATEGORIES + 1 {
            return Err(invalid(path, "more than 254 categories"));
        }

        let number = |name: &[u8]| categories.binary_search_by(|c| c[..].cmp(name)).unwrap() as u16;
        let entries: Vec<_> = rows.iter().map(|[id, name]| (*id, number(name))).collect();
        let index = IdIndex::new(b"p", &entries);
        let unknown = number(b"unknown");
        Ok(Self { index, categories, unknown })
    }

    #[inline(always)]
    pub fn category(&self, product: &[u8]) -> u16 {
        self.index.get(product).unwrap_or(self.unknown)
    }
}

/// Campaigns and their channels.
pub struct Campaigns {
    index: IdIndex,
    /// ID and channel. The last entry is `organic`, for sessions without a click.
    pub list: Vec<(Key, Key)>,
}

impl Campaigns {
    pub fn load(path: &Path) -> io::Result<Self> {
        let file = read_file(path)?;
        let rows: Vec<[&[u8]; 2]> = csv::rows(&file).filter(|[id, _]| !id.is_empty()).collect();
        if rows.len() >= u16::MAX as usize {
            return Err(invalid(path, "more than 65534 campaigns"));
        }
        let entries: Vec<_> = rows.iter().enumerate().map(|(i, [id, _])| (*id, i as u16)).collect();
        let index = IdIndex::new(b"c_", &entries);
        let organic = [&b"organic"[..]; 2];
        let list = rows.iter().chain([&organic]);
        let list = list.map(|r| (Key::from_bytes(r[0]), Key::from_bytes(r[1]))).collect();
        Ok(Self { index, list })
    }

    #[inline(always)]
    pub fn find(&self, id: &[u8]) -> Option<u16> {
        self.index.get(id)
    }

    pub fn organic(&self) -> usize {
        self.list.len() - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_finds_exact_ids_only() {
        let ids: [&[u8]; 6] = [b"p1", b"p42", b"p007", b"gift card", b"p131071", b"p131072"];
        let entries: Vec<_> = ids.iter().enumerate().map(|(i, id)| (*id, i as u16)).collect();
        let index = IdIndex::new(b"p", &entries);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(index.get(id), Some(i as u16));
        }
        for missing in ["", "p", "p7", "p01", "p2", "p43", "q1", "p1x", "p999999", "p1234567"] {
            assert_eq!(index.get(missing.as_bytes()), None, "{missing}");
        }
    }

    #[test]
    fn a_repeated_id_keeps_its_last_value() {
        let index = IdIndex::new(b"p", &[(b"p1", 1), (b"x", 2), (b"p1", 3), (b"x", 4)]);
        assert_eq!((index.get(b"p1"), index.get(b"x")), (Some(3), Some(4)));
    }

    #[test]
    fn json_strings() {
        let json = br#"{ "seed": 1, "window_start" : "a", "window_end":"b", "n": 5, "z": "c" }"#;
        assert_eq!(json_string(json, "window_start"), Some(&b"a"[..]));
        assert_eq!(json_string(json, "window_end"), Some(&b"b"[..]));
        assert_eq!(json_string(json, "n"), None);
        assert_eq!(json_string(json, "missing"), None);
    }
}
