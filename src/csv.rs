//! CSV rows with a fixed number of fields.
//!
//! A row counts only if it has exactly `N` fields and each field is either free of quotes or wrapped
//! in a single pair. Anything else is dropped. Fields never contain commas or newlines.

/// Zeroed bytes that must follow the text passed to [`for_each_row`].
pub const PADDING: usize = 64;

/// Calls `row` for every valid row that starts inside `text[start..own_end]`.
///
/// `text_len` is the length of the text, which must end in a newline and be followed by
/// [`PADDING`] zeroed bytes.
#[inline]
pub fn for_each_row<const N: usize>(
    text: &[u8],
    start: usize,
    own_end: usize,
    text_len: usize,
    mut row: impl FnMut([&[u8]; N]),
) {
    if start >= own_end || start >= text_len {
        return;
    }
    assert!(text.len() >= text_len + PADDING);
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 is available and the padding was checked.
        unsafe { for_each_row_avx2(text, start, own_end, text_len, &mut row) };
        return;
    }
    let mut start = start;
    for line in text[start..text_len].split_inclusive(|&b| b == b'\n') {
        if start >= own_end {
            return;
        }
        start += line.len();
        if let Some(fields) = parse_row(line.strip_suffix(b"\n").unwrap_or(line)) {
            row(fields);
        }
    }
}

/// Field boundaries of the row being scanned.
struct RowScan<const N: usize> {
    starts: [usize; N],
    ends: [usize; N],
    /// Commas seen so far. `N` stands for "too many".
    commas: usize,
    field_start: usize,
    quotes: u32,
}

impl<const N: usize> RowScan<N> {
    #[inline(always)]
    fn new(start: usize) -> Self {
        Self { starts: [0; N], ends: [0; N], commas: 0, field_start: start, quotes: 0 }
    }

    #[inline(always)]
    fn restart(&mut self, start: usize) {
        self.commas = 0;
        self.field_start = start;
        self.quotes = 0;
    }

    /// Adds the commas and quotes of one 64-byte block, given as bit masks.
    #[inline(always)]
    fn add(&mut self, mut commas: u64, quotes: u64, block: usize) {
        self.quotes += quotes.count_ones();
        if self.commas + commas.count_ones() as usize >= N {
            self.commas = N;
            return;
        }
        while commas != 0 {
            let comma = block + commas.trailing_zeros() as usize;
            self.starts[self.commas] = self.field_start;
            self.ends[self.commas] = comma;
            self.commas += 1;
            self.field_start = comma + 1;
            commas &= commas - 1;
        }
    }

    /// The fields of the row that ends at `end`, or None if it is not valid.
    #[inline(always)]
    fn finish<'a>(&mut self, text: &'a [u8], end: usize) -> Option<[&'a [u8]; N]> {
        if self.commas != N - 1 {
            return None;
        }
        self.starts[N - 1] = self.field_start;
        self.ends[N - 1] = end;
        let mut fields = [&[][..]; N];
        let mut wrapping_quotes = 0;
        for (i, field) in fields.iter_mut().enumerate() {
            let (start, end) = (self.starts[i], self.ends[i]);
            // SAFETY: the scan only records increasing positions inside `text`.
            unsafe {
                // Quotes come and go at random, so strip them without a branch.
                let wrapped = (end - start >= 2)
                    & (*text.get_unchecked(start) == b'"')
                    & (*text.get_unchecked(end.saturating_sub(1).max(start)) == b'"');
                *field = text.get_unchecked(start + wrapped as usize..end - wrapped as usize);
                wrapping_quotes += 2 * wrapped as u32;
            }
        }
        // Any quote that does not wrap a whole field makes the row invalid.
        (wrapping_quotes == self.quotes).then_some(fields)
    }
}

/// Scans 64 bytes at a time, turning newlines, commas and quotes into bit masks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn for_each_row_avx2<const N: usize>(
    text: &[u8],
    start: usize,
    own_end: usize,
    text_len: usize,
    row: &mut impl FnMut([&[u8]; N]),
) {
    use core::arch::x86_64::*;

    let masks = |block: usize| {
        // SAFETY: `block < text_len`, and `PADDING` readable bytes follow the text.
        let (lo, hi) = unsafe {
            let at = text.as_ptr().add(block);
            _mm_prefetch(at.wrapping_add(256) as *const i8, _MM_HINT_T0);
            (_mm256_loadu_si256(at.cast()), _mm256_loadu_si256(at.add(32).cast()))
        };
        let find = |byte: u8| {
            let byte = _mm256_set1_epi8(byte as i8);
            let lo = _mm256_movemask_epi8(_mm256_cmpeq_epi8(lo, byte)) as u32;
            let hi = _mm256_movemask_epi8(_mm256_cmpeq_epi8(hi, byte)) as u32;
            lo as u64 | ((hi as u64) << 32)
        };
        (find(b'\n'), find(b','), find(b'"'))
    };

    let mut scan = RowScan::<N>::new(start);
    let mut block = start;
    while block < text_len {
        let (newlines, commas, quotes) = masks(block);
        if newlines == 0 {
            scan.add(commas, quotes, block);
            block += 64;
            continue;
        }
        let before_newline = newlines ^ (newlines - 1);
        scan.add(commas & before_newline, quotes & before_newline, block);
        let end = block + newlines.trailing_zeros() as usize;
        if let Some(fields) = scan.finish(text, end) {
            call(row, fields);
        }
        // Start the next block at the next row, so most rows need only two.
        block = end + 1;
        if block >= own_end {
            return;
        }
        scan.restart(block);
    }
}

/// Keeps the row handler out of the scanning loop, which needs the registers for itself.
#[inline(never)]
fn call<const N: usize>(row: &mut impl FnMut([&[u8]; N]), fields: [&[u8]; N]) {
    row(fields);
}

/// Splits one line, without its newline, into exactly `N` fields.
pub fn parse_row<const N: usize>(line: &[u8]) -> Option<[&[u8]; N]> {
    let mut fields = [&[][..]; N];
    let mut count = 0;
    for field in line.split(|&b| b == b',') {
        *fields.get_mut(count)? = unquote(field)?;
        count += 1;
    }
    (count == N).then_some(fields)
}

fn unquote(field: &[u8]) -> Option<&[u8]> {
    let inner = match field {
        [b'"', inner @ .., b'"'] => inner,
        _ => field,
    };
    (!inner.contains(&b'"')).then_some(inner)
}

/// The rows of a whole file, without its header.
pub fn rows<const N: usize>(file: &[u8]) -> impl Iterator<Item = [&[u8]; N]> {
    file.split(|&b| b == b'\n').skip(1).filter_map(parse_row)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(text: &str, own_end: usize) -> Vec<Vec<String>> {
        let mut padded = text.as_bytes().to_vec();
        padded.resize(text.len() + PADDING, 0);
        let mut found = Vec::new();
        for_each_row::<3>(&padded, 0, own_end, text.len(), |row| {
            found.push(row.map(|f| String::from_utf8(f.to_vec()).unwrap()).to_vec());
        });
        found
    }

    #[test]
    fn both_parsers_agree_on_valid_and_broken_rows() {
        let long = "x".repeat(150);
        let pieces = [
            "a", "", "\"b\"", "\"", "\"\"", "c\"", "\"d", "e\"f", "\"\"\"\"", &long, "a,b", "a,b,c",
        ];
        for a in pieces {
            for b in pieces {
                for c in pieces {
                    let line = format!("{a},{b},{c}");
                    let expected: Vec<Vec<String>> = parse_row::<3>(line.as_bytes())
                        .iter()
                        .map(|row| row.map(|f| String::from_utf8(f.to_vec()).unwrap()).to_vec())
                        .collect();
                    let text = format!("{line}\n");
                    assert_eq!(scan(&text, text.len()), expected, "{line}");
                }
            }
        }
    }

    #[test]
    fn rows_are_unquoted() {
        assert_eq!(scan("a,\"b\",\"\"\n", 9), [["a", "b", ""]]);
        assert_eq!(scan("a,b\"c,d\n\n1,2,3\n", 15), [["1", "2", "3"]]);
    }

    #[test]
    fn only_rows_that_start_before_own_end_are_reported() {
        let text = "1,2,3\n4,5,6\n7,8,9\n";
        assert_eq!(scan(text, 6).len(), 1);
        assert_eq!(scan(text, 7).len(), 2);
        assert_eq!(scan(text, 18).len(), 3);
    }
}
