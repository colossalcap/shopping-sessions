//! Reads directories of CSV files in chunks, so that many workers can share one large file.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use crate::csv;
use crate::parallel::Queue;

/// Adds the file name to an I/O error.
pub fn with_path<T>(path: &Path, result: io::Result<T>) -> io::Result<T> {
    result.map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}

/// An error about the contents of an input file.
pub fn invalid(path: &Path, problem: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{}: {problem}", path.display()))
}

pub fn read_file(path: &Path) -> io::Result<Vec<u8>> {
    with_path(path, fs::read(path))
}

/// Every CSV file in one directory, cut into chunks that workers take from a shared queue.
pub struct ChunkedCsv {
    files: Vec<CsvFile>,
    chunks: Vec<Chunk>,
    queue: Queue,
}

struct CsvFile {
    path: PathBuf,
    file: File,
    len: u64,
    /// Offset of the first byte after the header line.
    data_start: u64,
}

struct Chunk {
    file: usize,
    start: u64,
    end: u64,
}

/// Text loaded for one chunk. The rows that belong to the chunk start in `start..own_end`; the last
/// one may continue past `own_end`, up to `len`.
struct Loaded {
    start: usize,
    own_end: usize,
    len: usize,
}

impl ChunkedCsv {
    /// A missing directory counts as empty.
    pub fn open(dir: &Path, chunk_bytes: usize) -> io::Result<Self> {
        let mut files = Vec::new();
        for path in csv_paths(dir)? {
            files.extend(with_path(&path, CsvFile::open(&path))?);
        }
        // Largest first, so that no worker is left with a big file at the end.
        files.sort_by_key(|f| std::cmp::Reverse(f.len));

        let mut chunks = Vec::new();
        for (file, f) in files.iter().enumerate() {
            let starts = (f.data_start..f.len).step_by(chunk_bytes.max(1));
            chunks.extend(starts.map(|start| Chunk {
                file,
                start,
                end: (start + chunk_bytes as u64).min(f.len),
            }));
        }
        let queue = Queue::new(chunks.len());
        Ok(Self { files, chunks, queue })
    }

    /// Bytes of CSV, without the headers.
    pub fn total_bytes(&self) -> usize {
        self.files.iter().map(|f| f.len - f.data_start).sum::<u64>() as usize
    }

    /// Takes the next chunk and calls `row` for each of its valid rows. Returns false when no chunks
    /// are left. `buf` is scratch space that the worker keeps between calls.
    #[inline(always)]
    pub fn next_chunk<const N: usize>(
        &self,
        buf: &mut Vec<u8>,
        row: impl FnMut([&[u8]; N]),
    ) -> bool {
        let Some(chunk) = self.queue.pop().map(|i| &self.chunks[i]) else { return false };
        let file = &self.files[chunk.file];
        match file.load(chunk, buf) {
            Ok(Some(text)) => csv::for_each_row(buf, text.start, text.own_end, text.len, row),
            Ok(None) => {}
            Err(e) => panic!("{}: {e}", file.path.display()),
        }
        true
    }
}

fn csv_paths(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    if dir.is_dir() {
        for entry in with_path(dir, fs::read_dir(dir))? {
            let path = entry?.path();
            if path.is_file() && path.extension().is_some_and(|e| e == "csv") {
                paths.push(path);
            }
        }
    }
    paths.sort();
    Ok(paths)
}

impl CsvFile {
    /// None if the file has nothing after its header.
    fn open(path: &Path) -> io::Result<Option<Self>> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let mut data_start = 0;
        let mut block = [0u8; 4096];
        loop {
            let read = read_at(&file, data_start, &mut block)?;
            match block[..read].iter().position(|&b| b == b'\n') {
                Some(newline) => {
                    data_start += newline as u64 + 1;
                    break;
                }
                None if read == 0 => return Ok(None),
                None => data_start += read as u64,
            }
        }
        let file = Self { path: path.to_path_buf(), file, len, data_start };
        Ok((data_start < len).then_some(file))
    }

    /// Loads a chunk and as much of what follows as its last row needs. None if no row starts in it.
    fn load(&self, chunk: &Chunk, buf: &mut Vec<u8>) -> io::Result<Option<Loaded>> {
        // Much more than a typical row, so that one read is almost always enough.
        const READ_AHEAD: usize = 4096;

        // Include the byte before the chunk: it tells whether a row starts at the first byte.
        let is_first = chunk.start == self.data_start;
        let from = chunk.start - !is_first as u64;
        let own_end = (chunk.end - from) as usize;
        let mut len = 0;
        let mut target = own_end + READ_AHEAD;
        loop {
            target = target.min((self.len - from) as usize);
            if buf.len() < target + 1 + csv::PADDING {
                buf.resize(target + 1 + csv::PADDING, 0);
            }
            len += read_at(&self.file, from + len as u64, &mut buf[len..target])?;
            if len < target || target as u64 == self.len - from {
                break; // end of file
            }
            if buf[own_end - 1..len].contains(&b'\n') {
                break;
            }
            target *= 2;
        }

        let own = &buf[..own_end.min(len)];
        let start = match own.iter().position(|&b| b == b'\n') {
            _ if is_first => 0,
            Some(newline) => newline + 1,
            None => return Ok(None),
        };
        if len > 0 && buf[len - 1] != b'\n' {
            buf[len] = b'\n';
            len += 1;
        }
        buf[len..len + csv::PADDING].fill(0);
        Ok((start < own_end).then_some(Loaded { start, own_end, len }))
    }
}

/// Fills `buf` from `offset`, stopping early only at the end of the file.
fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;
    #[cfg(windows)]
    use std::os::windows::fs::FileExt;

    let mut done = 0;
    while done < buf.len() {
        #[cfg(unix)]
        let read = file.read_at(&mut buf[done..], offset + done as u64);
        #[cfg(windows)]
        let read = file.seek_read(&mut buf[done..], offset + done as u64);
        match read {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every row must be reported exactly once wherever the chunk boundaries fall.
    #[test]
    fn chunk_size_does_not_change_the_rows() {
        let dir =
            std::env::temp_dir().join(format!("shopping-sessions-input-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let long = "x".repeat(10_000);
        let rows = ["1,a", "2,", "", "3,b", &format!("4,{long}"), "5,c", "", "6,d"];
        for ending in ["", "\n"] {
            fs::write(dir.join("a.csv"), format!("id,value\n{}{ending}", rows.join("\n"))).unwrap();
            fs::write(dir.join("b.csv"), "id,value\n").unwrap();
            fs::write(dir.join("c.csv"), "no newline").unwrap();
            for chunk_bytes in (1..40).chain([4096, 9_999, 1 << 20]) {
                let csv = ChunkedCsv::open(&dir, chunk_bytes).unwrap();
                let (mut buf, mut ids) = (Vec::new(), Vec::new());
                while csv.next_chunk(&mut buf, |[id, _]: [&[u8]; 2]| ids.push(id[0] - b'0')) {}
                assert_eq!(ids, [1, 2, 3, 4, 5, 6], "chunks of {chunk_bytes}");
            }
        }
        fs::remove_dir_all(&dir).unwrap();
    }
}
