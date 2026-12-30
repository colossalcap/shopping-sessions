//! Timestamps in the three accepted formats, as milliseconds since the Unix epoch:
//! `2026-10-01T08:30:00Z`, `2026-10-01T10:30:00+02:00` and `1790843400000`.

const MINUTE_MS: i64 = 60_000;
pub const DAY_MS: i64 = 86_400_000;

pub fn parse(s: &[u8]) -> Option<i64> {
    parse_with(s, parse_date)
}

/// Parses timestamps while remembering dates, which repeat across millions of rows.
pub struct Parser {
    last: CachedDate,
    dates: [CachedDate; Self::SLOTS],
}

#[derive(Clone, Copy)]
struct CachedDate {
    text: [u8; 10],
    epoch_ms: Option<i64>,
}

impl Parser {
    const SLOTS: usize = 256;

    pub fn new() -> Self {
        let empty = CachedDate { text: [0; 10], epoch_ms: None };
        Self { last: empty, dates: [empty; Self::SLOTS] }
    }

    #[inline(always)]
    pub fn parse(&mut self, s: &[u8]) -> Option<i64> {
        parse_with(s, |date| self.date(date))
    }

    #[inline(always)]
    fn date(&mut self, text: &[u8; 10]) -> Option<i64> {
        if self.last.text != *text {
            let head = u64::from_le_bytes(text[..8].try_into().unwrap());
            let tail = u16::from_le_bytes([text[8], text[9]]) as u64;
            let hash = (head ^ (tail << 48)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let slot = &mut self.dates[(hash >> 56) as usize];
            if slot.text != *text {
                *slot = CachedDate { text: *text, epoch_ms: parse_date(text) };
            }
            self.last = *slot;
        }
        self.last.epoch_ms
    }
}

#[inline(always)]
fn parse_with(s: &[u8], date: impl FnOnce(&[u8; 10]) -> Option<i64>) -> Option<i64> {
    let has_offset = s.len() == 25 && matches!(s[19], b'+' | b'-') && s[22] == b':';
    if has_offset || (s.len() == 20 && s[19] == b'Z') {
        if s[10] != b'T' || s[13] != b':' || s[16] != b':' {
            return None;
        }
        let local = date(s[..10].try_into().unwrap())? + parse_time(s[11..19].try_into().unwrap())?;
        if !has_offset {
            return Some(local);
        }
        let (hours, minutes) = (two_digits(s[20], s[21])?, two_digits(s[23], s[24])?);
        if hours > 23 || minutes > 59 {
            return None;
        }
        let offset = (hours * 60 + minutes) * MINUTE_MS;
        return Some(if s[19] == b'+' { local - offset } else { local + offset });
    }
    if s.len() == 13 {
        // Two overlapping groups of eight digits.
        let head = eight_digits(s[..8].try_into().unwrap())?;
        let tail = eight_digits(s[5..].try_into().unwrap())?;
        return Some((head * 100_000 + tail % 100_000) as i64);
    }
    if s.is_empty() || !s.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(s.iter().fold(0i64, |n, b| n.saturating_mul(10).saturating_add((b - b'0') as i64)))
}

#[inline]
fn two_digits(a: u8, b: u8) -> Option<i64> {
    (a.is_ascii_digit() && b.is_ascii_digit()).then(|| ((a - b'0') * 10 + (b - b'0')) as i64)
}

/// Subtracts `'0'` from eight bytes at once, or returns None if any of them is not a digit.
#[inline(always)]
fn digit_lanes(word: u64) -> Option<u64> {
    let digits = word.wrapping_sub(0x3030_3030_3030_3030);
    let above_nine = word.wrapping_add(0x4646_4646_4646_4646);
    ((word | digits | above_nine) & 0x8080_8080_8080_8080 == 0).then_some(digits)
}

#[inline(always)]
fn eight_digits(s: &[u8; 8]) -> Option<u64> {
    // Merge neighbours: 8 digits, then 4 pairs, then 2 groups of four, then one number.
    let mut v = digit_lanes(u64::from_le_bytes(*s))?;
    v = (v.wrapping_mul(10 * (1 << 8) + 1) >> 8) & 0x00FF_00FF_00FF_00FF;
    v = (v.wrapping_mul(100 * (1 << 16) + 1) >> 16) & 0x0000_FFFF_0000_FFFF;
    Some(v.wrapping_mul(10_000 * (1 << 32) + 1) >> 32)
}

/// Milliseconds into the day for `HH:MM:SS`. The caller has checked the colons.
#[inline(always)]
fn parse_time(s: &[u8; 8]) -> Option<i64> {
    // Overwrite the colons with '0' so that all eight bytes can be checked as digits.
    let word = u64::from_le_bytes(*s) & 0xFFFF_00FF_FF00_FFFF | 0x0000_3000_0030_0000;
    let digits = digit_lanes(word)?;
    let pair = |shift: u32| ((digits >> shift & 0xF) * 10 + (digits >> (shift + 8) & 0xF)) as i64;
    let (hour, minute, second) = (pair(0), pair(24), pair(48));
    (hour <= 23 && minute <= 59 && second <= 59)
        .then_some(((hour * 60 + minute) * 60 + second) * 1000)
}

/// Midnight UTC of a `YYYY-MM-DD` date.
fn parse_date(s: &[u8; 10]) -> Option<i64> {
    if s[4] != b'-' || s[7] != b'-' {
        return None;
    }
    let year = two_digits(s[0], s[1])? * 100 + two_digits(s[2], s[3])?;
    let month = two_digits(s[5], s[6])?;
    let day = two_digits(s[8], s[9])?;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        2 => 28 + leap as i64,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    (1..=days_in_month).contains(&day).then(|| days_from_civil(year, month, day) * DAY_MS)
}

/// Days since 1970-01-01 in the proleptic Gregorian calendar. Years are counted from March so that
/// the leap day comes last.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks the plain parser and the caching one, twice so that the second call hits the cache.
    fn check(text: &str, expected: Option<i64>) {
        let mut parser = Parser::new();
        assert_eq!(parse(text.as_bytes()), expected, "{text}");
        assert_eq!(parser.parse(text.as_bytes()), expected, "{text}");
        assert_eq!(parser.parse(text.as_bytes()), expected, "{text} (cached)");
    }

    #[test]
    fn the_three_formats_agree() {
        check("2026-10-01T08:30:00Z", Some(1_790_843_400_000));
        check("2026-10-01T10:30:00+02:00", Some(1_790_843_400_000));
        check("2026-10-01T03:00:00-05:30", Some(1_790_843_400_000));
        check("1790843400000", Some(1_790_843_400_000));
    }

    #[test]
    fn calendar_edges() {
        check("1970-01-01T00:00:00Z", Some(0));
        check("2024-02-29T00:00:00Z", Some(1_709_164_800_000));
        check("2000-02-29T23:59:59Z", Some(951_868_799_000));
        check("1969-12-31T23:59:59Z", Some(-1000));
        for invalid in
            ["2026-02-29", "2100-02-29", "2026-04-31", "2026-13-01", "2026-00-10", "2026-01-00"]
        {
            check(&format!("{invalid}T00:00:00Z"), None);
        }
    }

    #[test]
    fn other_lengths_of_digits_are_milliseconds() {
        check("0", Some(0));
        check("999", Some(999));
        check("12345678901234", Some(12_345_678_901_234));
        check("99999999999999999999", Some(i64::MAX));
        check("9999999999999999999999999", Some(i64::MAX));
    }

    #[test]
    fn malformed_text_is_rejected() {
        for text in [
            "",
            "bad-ts",
            "2026-10-01 08:30:00Z",
            "2026-10-01T08:30:00",
            "2026-10-01T24:00:00Z",
            "2026-10-01T08:60:00Z",
            "2026-10-01T08:30:60Z",
            "2026-10-01T08:3x:00Z",
            "2026-10-01T08-30-00Z",
            "2026/10/01T08:30:00Z",
            "2026-10-01T08:30:00+24:00",
            "2026-10-01T08:30:00+02:60",
            "2026-10-01T08:30:00 02:00",
            "179084340000x",
            "-790843400000",
            "+1790843400",
        ] {
            check(text, None);
        }
    }
}
