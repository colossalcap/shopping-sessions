//! 8-byte keys for user, product, campaign and click IDs.

use std::cmp::Ordering;

use crate::intern;

const INTERNED_BIT: u64 = 1 << 63;
const TAG_SHIFT: u32 = 55;
const LEN_SHIFT: u32 = 47;
const LEN_MASK: u64 = 0xFF;
const PTR_MASK: u64 = (1 << 47) - 1;
/// The bits that two interned keys must share before their bytes are worth comparing.
const TAG_AND_LEN: u64 = (0xFF << TAG_SHIFT) | (LEN_MASK << LEN_SHIFT);
#[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
const SEVEN_BIT_LANES: u64 = 0x7F7F_7F7F_7F7F_7F7F;

/// An ID squeezed into 64 bits.
///
/// - Bit 63 clear: up to nine ASCII bytes, seven bits each, first byte highest. Integer order is
///   byte order.
/// - Bit 63 set: the bytes are interned. The key holds an 8-bit hash tag, the length and the address
///   of the bytes, so reading them back needs no lock. IDs over 255 bytes have a zero length field
///   and hold a shard and index instead (see [`intern::oversized`]).
/// - Zero is [`Key::EMPTY`], which no ID maps to.
///
/// Equal IDs always produce equal keys, except through [`Key::from_bytes_unordered`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Key(pub u64);

impl Key {
    pub const EMPTY: Self = Self(0);

    #[inline(always)]
    pub fn from_bytes(s: &[u8]) -> Self {
        pack_inline(s).map_or_else(|| intern::intern(s), Self)
    }

    /// Like `from_bytes`, but equal long IDs get different keys. Cheaper, and enough for IDs such as
    /// click IDs that are only compared through [`Key::cmp_bytes`].
    #[inline(always)]
    pub fn from_bytes_unordered(s: &[u8]) -> Self {
        pack_inline(s).map_or_else(|| intern::store_copy(s), Self)
    }

    #[inline(always)]
    pub fn is_inline(self) -> bool {
        self.0 & INTERNED_BIT == 0
    }

    /// Key for bytes that live until the process exits, or None if they are too long to describe.
    #[inline(always)]
    pub fn for_interned(s: &'static [u8], hash: u64) -> Option<Self> {
        let ptr = s.as_ptr() as u64;
        let len = s.len() as u64;
        (len != 0 && len <= LEN_MASK && ptr <= PTR_MASK)
            .then(|| Self(INTERNED_BIT | Self::tag(s.len(), hash) | ptr))
    }

    pub fn for_oversized(shard: usize, index: u32) -> Self {
        Self(INTERNED_BIT | ((shard as u64) << 32) | index as u64)
    }

    #[inline(always)]
    fn tag(len: usize, hash: u64) -> u64 {
        (((hash >> 48) & 0xFF) << TAG_SHIFT) | ((len as u64) << LEN_SHIFT)
    }

    /// Whether this interned key stands for `s`, whose hash is `hash`.
    #[inline(always)]
    pub fn is_interned_copy_of(self, s: &[u8], hash: u64) -> bool {
        self.0 & TAG_AND_LEN == Self::tag(s.len(), hash) && self.interned_bytes() == s
    }

    #[inline(always)]
    pub fn interned_bytes(self) -> &'static [u8] {
        let len = ((self.0 >> LEN_SHIFT) & LEN_MASK) as usize;
        if len == 0 {
            return intern::oversized((self.0 >> 32) as usize & 0xFF, self.0 as u32);
        }
        // SAFETY: built by `for_interned`, whose bytes are immutable and never freed.
        unsafe { std::slice::from_raw_parts((self.0 & PTR_MASK) as *const u8, len) }
    }

    /// The ID's bytes. Inline IDs are unpacked into `buf`.
    #[inline(always)]
    pub fn bytes(self, buf: &mut [u8; 9]) -> &[u8] {
        if !self.is_inline() {
            return self.interned_bytes();
        }
        let first_eight = self.prefix();
        buf[..8].copy_from_slice(&first_eight.to_be_bytes());
        buf[8] = (self.0 & 0x7F) as u8;
        let len = match (self, buf[8]) {
            (Self::EMPTY, _) => 0,
            (_, 0) => 8 - (first_eight.trailing_zeros() / 8) as usize,
            _ => 9,
        };
        &buf[..len]
    }

    /// The first eight bytes as a big-endian number, padded with zeros.
    #[inline(always)]
    pub fn prefix(self) -> u64 {
        if !self.is_inline() {
            let s = self.interned_bytes();
            let mut first = [0u8; 8];
            let len = s.len().min(8);
            first[..len].copy_from_slice(&s[..len]);
            return u64::from_be_bytes(first);
        }
        spread_7_bit_lanes(self.0 >> 7)
    }

    /// Appends the ID as a Parquet BYTE_ARRAY: a 4-byte length, then the bytes.
    #[inline]
    pub fn write_parquet_bytes(self, out: &mut Vec<u8>) {
        let mut buf = [0u8; 9];
        let bytes = self.bytes(&mut buf);
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
    }

    #[inline(always)]
    pub fn hash64(self) -> u64 {
        mix(self.0 ^ (self.0 >> 32))
    }

    /// Compares the IDs byte by byte.
    #[inline]
    pub fn cmp_bytes(self, other: Self) -> Ordering {
        if self == other {
            return Ordering::Equal;
        }
        if self.is_inline() && other.is_inline() {
            return self.0.cmp(&other.0);
        }
        // IDs almost always differ within eight bytes, so this usually avoids the full comparison.
        self.prefix().cmp(&other.prefix()).then_with(|| {
            let (mut a, mut b) = ([0u8; 9], [0u8; 9]);
            self.bytes(&mut a).cmp(other.bytes(&mut b))
        })
    }
}

/// Multiplies by the golden ratio and folds the 128-bit product, so high and low bits are both usable.
#[inline(always)]
pub fn mix(x: u64) -> u64 {
    let r = (x as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (r as u64) ^ ((r >> 64) as u64)
}

/// Packs one to nine bytes in `0x01..=0x7F` into 63 bits, or None for anything else.
#[inline(always)]
pub fn pack_inline(s: &[u8]) -> Option<u64> {
    let len = s.len();
    if !(1..=9).contains(&len) {
        return None;
    }
    let word = load_up_to_8(s);
    // Fill the unused high bytes with 1 so that only real bytes can look like zero.
    let filled = word | (!0u64).checked_shl(len as u32 * 8).unwrap_or(0) & 0x0101_0101_0101_0101;
    let has_zero = filled.wrapping_sub(0x0101_0101_0101_0101);
    if (word | has_zero) & 0x8080_8080_8080_8080 != 0 {
        return None;
    }
    let packed = gather_7_bit_lanes(word.swap_bytes()) << 7;
    if len < 9 {
        return Some(packed);
    }
    (1..0x80).contains(&s[8]).then(|| packed | s[8] as u64)
}

/// The first eight bytes (or fewer) as a little-endian number.
#[inline(always)]
fn load_up_to_8(s: &[u8]) -> u64 {
    let len = s.len().min(8);
    let u32_at = |i: usize| u32::from_le_bytes(s[i..i + 4].try_into().unwrap()) as u64;
    match len {
        8 => u64::from_le_bytes(s[..8].try_into().unwrap()),
        // Two overlapping loads cover four to seven bytes.
        4.. => u32_at(0) | (u32_at(len - 4) << ((len - 4) * 8)),
        _ => s[..len].iter().rev().fold(0, |word, &b| (word << 8) | b as u64),
    }
}

#[inline(always)]
fn gather_7_bit_lanes(word: u64) -> u64 {
    #[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
    unsafe {
        core::arch::x86_64::_pext_u64(word, SEVEN_BIT_LANES)
    }
    #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
    {
        word.to_be_bytes().iter().fold(0, |acc, &b| (acc << 7) | (b & 0x7F) as u64)
    }
}

#[inline(always)]
fn spread_7_bit_lanes(packed: u64) -> u64 {
    #[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
    unsafe {
        core::arch::x86_64::_pdep_u64(packed, SEVEN_BIT_LANES)
    }
    #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
    {
        (0..8).fold(0, |acc, lane| acc | (((packed >> (lane * 7)) & 0x7F) << (lane * 8)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IDS: [&str; 16] = [
        "a",
        "b",
        "ab",
        "abc",
        "abcd",
        "abcde",
        "u1234567",
        "u12345678",
        "u123456789",
        "u12345679",
        "ü",
        "\0",
        "a\0",
        "a longer id that is interned",
        "a longer id that is interned!",
        "~~~~~~~~~",
    ];

    #[test]
    fn bytes_round_trip() {
        for id in IDS.iter().map(|s| s.as_bytes()).chain([&[b'x'; 255][..], &[b'x'; 300], b""]) {
            let mut buf = [0u8; 9];
            assert_eq!(Key::from_bytes(id).bytes(&mut buf), id);
            assert_eq!(Key::from_bytes_unordered(id).bytes(&mut buf), id);
        }
    }

    #[test]
    fn equal_ids_have_equal_keys_and_nothing_maps_to_empty() {
        for a in IDS {
            assert_ne!(Key::from_bytes(a.as_bytes()), Key::EMPTY);
            for b in IDS {
                assert_eq!(Key::from_bytes(a.as_bytes()) == Key::from_bytes(b.as_bytes()), a == b);
            }
        }
    }

    #[test]
    fn order_is_byte_order() {
        for a in IDS {
            for b in IDS {
                let (ka, kb) = (Key::from_bytes(a.as_bytes()), Key::from_bytes(b.as_bytes()));
                assert_eq!(ka.cmp_bytes(kb), a.as_bytes().cmp(b.as_bytes()), "{a:?} {b:?}");
            }
        }
    }
}
