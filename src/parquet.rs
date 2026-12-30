//! Writes the two output tables as Parquet files.
//!
//! Only what these tables need is implemented: version 1 data pages, one page per column chunk,
//! PLAIN or dictionary encoding, and Snappy compression.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::catalog::{Campaigns, Window};
use crate::input::with_path;
use crate::key::Key;
use crate::sessions::CampaignTotals;
use crate::snappy::Compressor;
use crate::system;
use crate::thrift::{Struct, Type};

const ROWS_PER_GROUP: usize = 500_000;

/// One row of the user table.
pub struct UserDay {
    pub person: Key,
    /// Days since 1970-01-01.
    pub day: i32,
    pub sessions: i32,
    pub events: i32,
    pub revenue_cents: i64,
    /// Index into the category names. None if nothing was bought.
    pub top_category: Option<usize>,
}

/// Writes one worker's part of `user_daily`. The file is created with the first row group.
pub struct UserDailyWriter<'a> {
    path: PathBuf,
    categories: &'a [Vec<u8>],
    /// Whether to write a file even if there are no rows. One worker has to.
    always_write: bool,
    file: Option<ParquetFile>,
    rows: usize,
    // PLAIN values of the current row group.
    users: Vec<u8>,
    days: Vec<u8>,
    sessions: Vec<u8>,
    events: Vec<u8>,
    revenue: Vec<u8>,
    top_categories: Vec<u8>,
    /// One bit per row, set if the row has a top category.
    has_category: Vec<u8>,
    /// The latest person and their encoded ID. Rows of a person are next to each other.
    encoded_person: (Key, Vec<u8>),
}

const USER_COLUMNS: [Column; 6] = [
    Column::string("user_id"),
    Column::date("day"),
    Column::int32("sessions"),
    Column::int32("events"),
    Column::int64("revenue_cents"),
    Column::string("top_category").optional(),
];

impl<'a> UserDailyWriter<'a> {
    pub fn new(output: &Path, worker: usize, categories: &'a [Vec<u8>]) -> Self {
        Self {
            path: output.join("user_daily").join(format!("part-{worker}.parquet")),
            categories,
            always_write: worker == 0,
            file: None,
            rows: 0,
            users: Vec::with_capacity(1 << 20),
            days: Vec::with_capacity(1 << 18),
            sessions: Vec::with_capacity(1 << 18),
            events: Vec::with_capacity(1 << 18),
            revenue: Vec::with_capacity(1 << 19),
            top_categories: Vec::with_capacity(1 << 18),
            has_category: Vec::with_capacity(ROWS_PER_GROUP / 8 + 1),
            encoded_person: (Key::EMPTY, Vec::new()),
        }
    }

    #[inline(always)]
    pub fn push(&mut self, row: UserDay) -> io::Result<()> {
        let (person, encoded) = &mut self.encoded_person;
        if *person != row.person {
            *person = row.person;
            encoded.clear();
            row.person.write_parquet_bytes(encoded);
        }
        self.users.extend_from_slice(encoded);
        self.days.extend_from_slice(&row.day.to_le_bytes());
        self.sessions.extend_from_slice(&row.sessions.to_le_bytes());
        self.events.extend_from_slice(&row.events.to_le_bytes());
        self.revenue.extend_from_slice(&row.revenue_cents.to_le_bytes());
        if self.rows.is_multiple_of(8) {
            self.has_category.push(0);
        }
        if let Some(category) = row.top_category {
            self.has_category[self.rows / 8] |= 1 << (self.rows % 8);
            let name = &self.categories[category];
            self.top_categories.extend_from_slice(&(name.len() as u32).to_le_bytes());
            self.top_categories.extend_from_slice(name);
        }
        self.rows += 1;
        if self.rows == ROWS_PER_GROUP { self.write_row_group() } else { Ok(()) }
    }

    fn write_row_group(&mut self) -> io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            none => none.insert(ParquetFile::create(&self.path, &USER_COLUMNS)?),
        };
        file.start_row_group(self.rows);
        file.write_plain(&[&self.users])?;
        file.write_small_ints(&self.days)?;
        file.write_small_ints(&self.sessions)?;
        file.write_small_ints(&self.events)?;
        file.write_plain(&[&self.revenue])?;
        file.write_plain(&[&definition_levels(&self.has_category), &self.top_categories])?;
        // Let the disk start on these pages while the next ones are computed.
        file.out.flush()?;
        system::start_writeback(file.out.get_ref());

        self.rows = 0;
        for buffer in [
            &mut self.users,
            &mut self.days,
            &mut self.sessions,
            &mut self.events,
            &mut self.revenue,
            &mut self.top_categories,
            &mut self.has_category,
        ] {
            buffer.clear();
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        if self.rows > 0 {
            self.write_row_group()?;
        }
        match self.file {
            Some(file) => file.finish(),
            None if self.always_write => ParquetFile::create(&self.path, &USER_COLUMNS)?.finish(),
            None => Ok(()),
        }
    }
}

const CAMPAIGN_COLUMNS: [Column; 7] = [
    Column::string("campaign_id"),
    Column::string("channel"),
    Column::date("day"),
    Column::int32("sessions"),
    Column::int32("purchasing_sessions"),
    Column::int64("revenue_cents"),
    Column::int32("assisted_sessions"),
];

/// Writes `campaign_daily`. `totals` holds `window.num_days()` entries per campaign; days without
/// any session are left out.
pub fn write_campaign_daily(
    output: &Path,
    totals: &[CampaignTotals],
    campaigns: &Campaigns,
    window: &Window,
) -> io::Result<()> {
    let per_campaign = totals.chunks(window.num_days()).zip(&campaigns.list);
    let rows: Vec<_> = per_campaign
        .flat_map(|(days, campaign)| {
            (window.first_day()..).zip(days).map(move |(day, totals)| (campaign, day, totals))
        })
        .filter(|(_, _, t)| t.sessions > 0 || t.assisted_sessions > 0)
        .collect();

    let mut file =
        ParquetFile::create(&output.join("campaign_daily/part-0.parquet"), &CAMPAIGN_COLUMNS)?;
    for rows in rows.chunks(ROWS_PER_GROUP) {
        let int32 = |value: fn(&CampaignTotals) -> i32| -> Vec<u8> {
            rows.iter().flat_map(|(_, _, totals)| value(totals).to_le_bytes()).collect()
        };
        let (mut ids, mut channels) = (Vec::new(), Vec::new());
        for ((id, channel), _, _) in rows {
            id.write_parquet_bytes(&mut ids);
            channel.write_parquet_bytes(&mut channels);
        }
        let days: Vec<u8> = rows.iter().flat_map(|(_, day, _)| day.to_le_bytes()).collect();
        let revenue: Vec<u8> =
            rows.iter().flat_map(|(_, _, t)| t.revenue_cents.to_le_bytes()).collect();

        file.start_row_group(rows.len());
        file.write_plain(&[&ids])?;
        file.write_plain(&[&channels])?;
        file.write_plain(&[&days])?;
        file.write_plain(&[&int32(|t| t.sessions)])?;
        file.write_plain(&[&int32(|t| t.purchasing_sessions)])?;
        file.write_plain(&[&revenue])?;
        file.write_plain(&[&int32(|t| t.assisted_sessions)])?;
    }
    file.finish()
}

// ---------------------------------------------------------------------------
// File format
// ---------------------------------------------------------------------------

// Numbers from the Parquet format definition.
const TYPE_INT32: i32 = 1;
const TYPE_INT64: i32 = 2;
const TYPE_BYTE_ARRAY: i32 = 6;
const ENCODING_PLAIN: i32 = 0;
const ENCODING_DICTIONARY: i32 = 2;
const ENCODING_RLE: i32 = 3;
const CODEC_SNAPPY: i32 = 1;
const PAGE_DATA: i32 = 0;
const PAGE_DICTIONARY: i32 = 2;

struct Column {
    name: &'static str,
    physical_type: i32,
    /// The older `ConvertedType` and the newer `LogicalType` that say what the values mean.
    meaning: Option<(i32, i16)>,
    optional: bool,
}

impl Column {
    const fn new(name: &'static str, physical_type: i32, meaning: Option<(i32, i16)>) -> Self {
        Self { name, physical_type, meaning, optional: false }
    }

    const fn string(name: &'static str) -> Self {
        Self::new(name, TYPE_BYTE_ARRAY, Some((0, 1)))
    }

    const fn date(name: &'static str) -> Self {
        Self::new(name, TYPE_INT32, Some((6, 6)))
    }

    const fn int32(name: &'static str) -> Self {
        Self::new(name, TYPE_INT32, None)
    }

    const fn int64(name: &'static str) -> Self {
        Self::new(name, TYPE_INT64, None)
    }

    const fn optional(mut self) -> Self {
        self.optional = true;
        self
    }
}

/// Where a column chunk ended up in the file.
struct ChunkInfo {
    dictionary_offset: Option<u64>,
    data_offset: u64,
    bytes: u64,
    uncompressed_bytes: u64,
}

struct RowGroup {
    rows: usize,
    offset: u64,
    chunks: Vec<ChunkInfo>,
}

struct ParquetFile {
    out: BufWriter<File>,
    offset: u64,
    columns: &'static [Column],
    row_groups: Vec<RowGroup>,
    compressor: Compressor,
    dictionary: DictionaryEncoder,
}

impl ParquetFile {
    /// Creates the file and its directory.
    fn create(path: &Path, columns: &'static [Column]) -> io::Result<Self> {
        let create = || {
            fs::create_dir_all(path.parent().unwrap())?;
            File::create(path)
        };
        let mut out = BufWriter::with_capacity(1 << 20, with_path(path, create())?);
        out.write_all(b"PAR1")?;
        Ok(Self {
            out,
            offset: 4,
            columns,
            row_groups: Vec::new(),
            compressor: Compressor::new(),
            dictionary: DictionaryEncoder::new(),
        })
    }

    /// Starts a row group. Its columns must follow in schema order.
    fn start_row_group(&mut self, rows: usize) {
        self.row_groups.push(RowGroup { rows, offset: self.offset, chunks: Vec::new() });
    }

    fn current_group(&mut self) -> &mut RowGroup {
        self.row_groups.last_mut().expect("a row group has been started")
    }

    /// Writes a column chunk from PLAIN values, given in pieces.
    fn write_plain(&mut self, values: &[&[u8]]) -> io::Result<()> {
        let data_offset = self.offset;
        let rows = self.current_group().rows;
        let uncompressed_bytes = self.write_page(PAGE_DATA, rows, ENCODING_PLAIN, values)?;
        let bytes = self.offset - data_offset;
        let chunk = ChunkInfo { dictionary_offset: None, data_offset, bytes, uncompressed_bytes };
        self.current_group().chunks.push(chunk);
        Ok(())
    }

    /// Writes a column chunk of 32-bit integers, with a dictionary if there are few distinct values.
    fn write_small_ints(&mut self, values: &[u8]) -> io::Result<()> {
        let mut dictionary = std::mem::take(&mut self.dictionary);
        let result = if dictionary.encode(values) {
            self.write_with_dictionary(&dictionary)
        } else {
            self.write_plain(&[values])
        };
        self.dictionary = dictionary;
        result
    }

    fn write_with_dictionary(&mut self, dictionary: &DictionaryEncoder) -> io::Result<()> {
        let start = self.offset;
        let rows = self.current_group().rows;
        let entries = dictionary.values.len() / 4;
        let mut uncompressed_bytes =
            self.write_page(PAGE_DICTIONARY, entries, ENCODING_DICTIONARY, &[&dictionary.values])?;
        let data_offset = self.offset;
        uncompressed_bytes +=
            self.write_page(PAGE_DATA, rows, ENCODING_DICTIONARY, &[&dictionary.indices])?;
        let bytes = self.offset - start;
        let dictionary_offset = Some(start);
        let chunk = ChunkInfo { dictionary_offset, data_offset, bytes, uncompressed_bytes };
        self.current_group().chunks.push(chunk);
        Ok(())
    }

    /// Compresses and writes one page. Returns its size before compression, with its header.
    fn write_page(
        &mut self,
        page_type: i32,
        values: usize,
        encoding: i32,
        content: &[&[u8]],
    ) -> io::Result<u64> {
        let joined;
        let content = match content {
            [single] => *single,
            pieces => {
                joined = pieces.concat();
                &joined
            }
        };
        let compressed = self.compressor.compress(content);

        let mut header = Struct::new();
        header.i32(1, page_type);
        header.i32(2, content.len() as i32);
        header.i32(3, compressed.len() as i32);
        let mut details = Struct::new();
        details.i32(1, values as i32);
        details.i32(2, encoding);
        if page_type == PAGE_DATA {
            details.i32(3, ENCODING_RLE); // definition levels
            details.i32(4, ENCODING_RLE); // repetition levels
            header.structure(5, details);
        } else {
            header.structure(7, details);
        }
        let header = header.finish();
        self.out.write_all(&header)?;
        self.out.write_all(compressed)?;
        self.offset += (header.len() + compressed.len()) as u64;
        Ok((header.len() + content.len()) as u64)
    }

    /// Writes the footer.
    fn finish(mut self) -> io::Result<()> {
        let mut meta = Struct::new();
        meta.i32(1, 1); // format version
        meta.list(2, Type::Struct, self.schema());
        meta.i64(3, self.row_groups.iter().map(|g| g.rows as i64).sum());
        let groups = self.row_groups.iter().enumerate();
        meta.list(4, Type::Struct, groups.map(|(i, g)| self.row_group_metadata(i, g)).collect());
        meta.string(6, "shopping-sessions");
        let footer = meta.finish();
        self.out.write_all(&footer)?;
        self.out.write_all(&(footer.len() as u32).to_le_bytes())?;
        self.out.write_all(b"PAR1")?;
        self.out.flush()
    }

    /// A root element, then one element per column.
    fn schema(&self) -> Vec<Vec<u8>> {
        let mut root = Struct::new();
        root.string(4, "root");
        root.i32(5, self.columns.len() as i32);
        let mut elements = vec![root.finish()];
        for column in self.columns {
            let mut element = Struct::new();
            element.i32(1, column.physical_type);
            element.i32(3, column.optional as i32);
            element.string(4, column.name);
            if let Some((converted, logical)) = column.meaning {
                element.i32(6, converted);
                let mut logical_type = Struct::new();
                logical_type.structure(logical, Struct::new());
                element.structure(10, logical_type);
            }
            elements.push(element.finish());
        }
        elements
    }

    fn row_group_metadata(&self, index: usize, group: &RowGroup) -> Vec<u8> {
        let chunks = self.columns.iter().zip(&group.chunks);
        let mut meta = Struct::new();
        meta.list(1, Type::Struct, chunks.map(|(c, i)| chunk_metadata(c, i, group.rows)).collect());
        meta.i64(2, group.chunks.iter().map(|c| c.uncompressed_bytes as i64).sum());
        meta.i64(3, group.rows as i64);
        meta.i64(5, group.offset as i64);
        meta.i64(6, group.chunks.iter().map(|c| c.bytes as i64).sum());
        meta.i16(7, index as i16);
        meta.finish()
    }
}

fn chunk_metadata(column: &Column, chunk: &ChunkInfo, rows: usize) -> Vec<u8> {
    let encoding =
        if chunk.dictionary_offset.is_some() { ENCODING_DICTIONARY } else { ENCODING_PLAIN };
    let mut meta = Struct::new();
    meta.i32(1, column.physical_type);
    meta.list_i32(2, &[encoding, ENCODING_RLE]);
    meta.list_string(3, &[column.name]);
    meta.i32(4, CODEC_SNAPPY);
    meta.i64(5, rows as i64);
    meta.i64(6, chunk.uncompressed_bytes as i64);
    meta.i64(7, chunk.bytes as i64);
    meta.i64(9, chunk.data_offset as i64);
    if let Some(offset) = chunk.dictionary_offset {
        meta.i64(11, offset as i64);
    }
    let mut outer = Struct::new();
    outer.i64(2, chunk.dictionary_offset.unwrap_or(chunk.data_offset) as i64);
    outer.structure(3, meta);
    outer.finish()
}

/// Definition levels of an optional column: a 4-byte length, then the bitmap in runs of up to 63
/// bytes, each after a header that says how many groups of eight values follow.
fn definition_levels(bitmap: &[u8]) -> Vec<u8> {
    let mut out = vec![0; 4];
    for run in bitmap.chunks(63) {
        out.push((run.len() as u8) << 1 | 1);
        out.extend_from_slice(run);
    }
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_le_bytes());
    out
}

/// Encodes integers as indices into a list of distinct values.
#[derive(Default)]
struct DictionaryEncoder {
    /// Index plus one by value, or zero. Allocated on first use.
    index_of: Vec<u16>,
    /// The distinct values, PLAIN.
    values: Vec<u8>,
    /// Bit width, then all indices as one bit-packed run.
    indices: Vec<u8>,
}

impl DictionaryEncoder {
    const MAX_VALUE: usize = 1 << 16;
    const MAX_ENTRIES: usize = 4096;

    fn new() -> Self {
        Self::default()
    }

    /// Encodes little-endian 32-bit integers. Returns false if there are too many distinct values, or
    /// if any is negative or large.
    fn encode(&mut self, values: &[u8]) -> bool {
        self.index_of.clear();
        self.index_of.resize(Self::MAX_VALUE, 0);
        self.values.clear();
        let (values, _) = values.as_chunks::<4>();
        let mut entries = 0;
        for value in values {
            let Some(index) = self.index_of.get_mut(u32::from_le_bytes(*value) as usize) else {
                return false;
            };
            if *index == 0 {
                if entries == Self::MAX_ENTRIES {
                    return false;
                }
                entries += 1;
                *index = entries as u16;
                self.values.extend_from_slice(value);
            }
        }

        let width = entries.max(2).next_power_of_two().trailing_zeros();
        let groups = values.len().div_ceil(8);
        self.indices.clear();
        self.indices.push(width as u8);
        crate::snappy::put_varint(&mut self.indices, (groups as u64) << 1 | 1);
        let end = self.indices.len() + groups * width as usize;
        let (mut bits, mut len) = (0u64, 0);
        for value in values {
            let index = self.index_of[u32::from_le_bytes(*value) as usize] - 1;
            bits |= (index as u64) << len;
            len += width;
            while len >= 8 {
                self.indices.push(bits as u8);
                bits >>= 8;
                len -= 8;
            }
        }
        if len > 0 {
            self.indices.push(bits as u8);
        }
        // The last group is always complete.
        self.indices.resize(end, 0);
        true
    }
}
