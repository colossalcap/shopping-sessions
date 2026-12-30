//! Building blocks shared by the parallel phases: worker threads, a work queue and shard storage.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// Runs `work(worker)` on `count` threads and returns the results in worker order.
pub fn run_workers<T: Send>(count: usize, work: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let work = &work;
    thread::scope(|s| {
        let handles: Vec<_> = (0..count).map(|worker| s.spawn(move || work(worker))).collect();
        handles.into_iter().map(|h| h.join().expect("worker thread panicked")).collect()
    })
}

/// Hands out the numbers `0..len`, each to one worker.
pub struct Queue {
    next: AtomicUsize,
    len: usize,
}

impl Queue {
    pub fn new(len: usize) -> Self {
        Self { next: AtomicUsize::new(0), len }
    }

    #[inline]
    pub fn pop(&self) -> Option<usize> {
        let i = self.next.fetch_add(1, Ordering::Relaxed);
        (i < self.len).then_some(i)
    }
}

/// The part of `0..len` that belongs to `worker` when it is split evenly between `workers`.
#[inline(always)]
pub fn share(len: usize, workers: usize, worker: usize) -> std::ops::Range<usize> {
    len * worker / workers..len * (worker + 1) / workers
}

/// A buffer that several threads fill at once, each writing its own elements.
pub struct SharedBuf<T>(Vec<UnsafeCell<T>>);

// SAFETY: `write` makes callers promise that no element is touched by two threads.
unsafe impl<T: Send> Sync for SharedBuf<T> {}

impl<T: Copy> SharedBuf<T> {
    pub fn new(values: Vec<T>) -> Self {
        let mut values = std::mem::ManuallyDrop::new(values);
        // SAFETY: UnsafeCell<T> has the same layout as T.
        Self(unsafe {
            Vec::from_raw_parts(values.as_mut_ptr().cast(), values.len(), values.capacity())
        })
    }

    pub fn into_inner(self) -> Vec<T> {
        let mut cells = std::mem::ManuallyDrop::new(self.0);
        // SAFETY: as in `new`.
        unsafe { Vec::from_raw_parts(cells.as_mut_ptr().cast(), cells.len(), cells.capacity()) }
    }

    /// # Safety
    /// While threads share the buffer, each element may be written by only one of them.
    #[inline(always)]
    pub unsafe fn write(&self, index: usize, value: T) {
        unsafe { *self.0[index].get() = value };
    }
}

/// Rows scattered by every worker into its own set of shards. The next phase takes one shard at a
/// time, from all workers, so the rows never have to be merged.
pub struct Sharded<T> {
    workers: Vec<Vec<UnsafeCell<Vec<T>>>>,
}

// SAFETY: `take` hands the rows of a shard to one thread only.
unsafe impl<T: Send> Sync for Sharded<T> {}

impl<T> Sharded<T> {
    pub fn new(workers: Vec<Vec<Vec<T>>>) -> Self {
        let cells = |shards: Vec<Vec<T>>| shards.into_iter().map(UnsafeCell::new).collect();
        Self { workers: workers.into_iter().map(cells).collect() }
    }

    /// Takes the rows of `shard`, one Vec per worker.
    ///
    /// # Safety
    /// Only one thread may use a given shard, here or in `shard_len`.
    pub unsafe fn take(&self, shard: usize) -> impl Iterator<Item = Vec<T>> {
        self.workers.iter().map(move |shards| std::mem::take(unsafe { &mut *shards[shard].get() }))
    }

    /// Number of rows in every shard.
    pub fn shard_lens(&mut self) -> Vec<usize> {
        let mut lens = vec![0; self.workers.first().map_or(0, Vec::len)];
        for shards in &mut self.workers {
            for (len, rows) in lens.iter_mut().zip(shards) {
                *len += rows.get_mut().len();
            }
        }
        lens
    }
}

/// One empty Vec per shard, each with room for `capacity` rows.
pub fn empty_shards<T>(shards: usize, capacity: usize) -> Vec<Vec<T>> {
    (0..shards).map(|_| Vec::with_capacity(capacity)).collect()
}

/// Scatters rows to shards through a cache line per shard.
///
/// Writing straight to hundreds of Vecs makes the CPU read each destination line before changing it.
/// Collecting a full 64-byte line first lets it go out with non-temporal stores, which skip that
/// read. Groups that are not 64 bytes, or not aligned, are copied normally.
pub struct Scatter<T, const GROUP: usize> {
    pending: Vec<[T; GROUP]>,
    pending_len: Vec<u8>,
    shards: Vec<Vec<T>>,
}

impl<T: Copy + Default, const GROUP: usize> Scatter<T, GROUP> {
    pub fn new(shards: usize, capacity: usize) -> Self {
        Self {
            pending: vec![[T::default(); GROUP]; shards],
            pending_len: vec![0; shards],
            shards: empty_shards(shards, capacity),
        }
    }

    #[inline(always)]
    pub fn push(&mut self, shard: usize, row: T) {
        let (group, len) = (&mut self.pending[shard], &mut self.pending_len[shard]);
        group[*len as usize % GROUP] = row;
        *len += 1;
        if *len as usize == GROUP {
            *len = 0;
            append_group(&mut self.shards[shard], group);
        }
    }

    pub fn finish(mut self) -> Vec<Vec<T>> {
        for (i, shard) in self.shards.iter_mut().enumerate() {
            shard.extend_from_slice(&self.pending[i][..self.pending_len[i] as usize]);
        }
        // Make the streamed lines visible before other threads read them.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            std::arch::x86_64::_mm_sfence();
        }
        self.shards
    }
}

#[inline(always)]
fn append_group<T: Copy, const GROUP: usize>(rows: &mut Vec<T>, group: &[T; GROUP]) {
    #[cfg(all(target_arch = "x86_64", target_feature = "avx"))]
    {
        use std::arch::x86_64::{__m256i, _mm256_loadu_si256, _mm256_stream_si256};
        rows.reserve(GROUP);
        let len = rows.len();
        // SAFETY: `reserve` made room for the group, and the alignment is checked.
        unsafe {
            let to = rows.as_mut_ptr().add(len) as *mut __m256i;
            if size_of::<[T; GROUP]>() == 64 && (to as usize).is_multiple_of(64) {
                let from = group.as_ptr() as *const __m256i;
                _mm256_stream_si256(to, _mm256_loadu_si256(from));
                _mm256_stream_si256(to.add(1), _mm256_loadu_si256(from.add(1)));
                rows.set_len(len + GROUP);
                return;
            }
        }
    }
    rows.extend_from_slice(group);
}

#[inline(always)]
pub fn prefetch<T>(value: *const T) {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch(value as *const i8, _MM_HINT_T0);
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = value;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scatter_keeps_every_row_in_order() {
        let mut scatter: Scatter<u128, 4> = Scatter::new(3, 5000);
        for i in 0..10_001u128 {
            scatter.push(i as usize % 3, i);
        }
        for (shard, rows) in scatter.finish().iter().enumerate() {
            assert!(rows.iter().copied().eq((shard as u128..10_001).step_by(3)));
        }
    }

    #[test]
    fn shares_cover_the_range_once() {
        let joined: Vec<usize> = (0..7).flat_map(|w| share(100, 7, w)).collect();
        assert_eq!(joined, (0..100).collect::<Vec<_>>());
    }
}
