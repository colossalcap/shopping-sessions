//! Linux-specific tuning: a huge-page allocator, early disk writes and a fast exit.
//! Other systems use the standard behaviour.

use std::fs::File;

#[cfg(target_os = "linux")]
mod linux_sys {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ptr;
    use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};

    const HUGE_PAGE: usize = 2 << 20;
    const ARENA_SIZE: usize = 8 << 20;
    const MED_MIN: usize = 32 << 10;
    const PROT_READ: i32 = 1;
    const PROT_WRITE: i32 = 2;
    const MAP_PRIVATE: i32 = 2;
    const MAP_ANONYMOUS: i32 = 0x20;
    const MAP_NORESERVE: i32 = 0x4000;
    const MADV_HUGEPAGE: i32 = 14;
    const MADV_DONTNEED: i32 = 4;

    // Every huge-aligned mapping, so `exit_fast` can release them in parallel. Slots past
    // MAX_REGIONS are simply not tracked (the kernel still reclaims them at exit).
    const MAX_REGIONS: usize = 16384;
    static REGION_COUNT: AtomicUsize = AtomicUsize::new(0);
    static REGION_ADDR: [AtomicUsize; MAX_REGIONS] = [const { AtomicUsize::new(0) }; MAX_REGIONS];
    static REGION_LEN: [AtomicUsize; MAX_REGIONS] = [const { AtomicUsize::new(0) }; MAX_REGIONS];

    unsafe extern "C" {
        fn mmap(addr: *mut u8, len: usize, prot: i32, flags: i32, fd: i32, offset: i64) -> *mut u8;
        fn munmap(addr: *mut u8, len: usize) -> i32;
        fn madvise(addr: *mut u8, len: usize, advice: i32) -> i32;
        fn _exit(status: i32) -> !;
    }

    #[inline]
    unsafe fn map_huge_aligned(min_bytes: usize) -> (*mut u8, usize) {
        let len = (min_bytes.max(HUGE_PAGE) + HUGE_PAGE - 1) & !(HUGE_PAGE - 1);
        let map_len = len + HUGE_PAGE;
        let raw = unsafe {
            mmap(
                ptr::null_mut(),
                map_len,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                -1,
                0,
            )
        };
        if raw as usize == usize::MAX {
            return (ptr::null_mut(), 0);
        }
        let raw_addr = raw as usize;
        let aligned_addr = (raw_addr + HUGE_PAGE - 1) & !(HUGE_PAGE - 1);
        let head = aligned_addr - raw_addr;
        let tail_start = aligned_addr + len;
        let tail = (raw_addr + map_len) - tail_start;
        unsafe {
            if head > 0 {
                munmap(raw, head);
            }
            if tail > 0 {
                munmap(tail_start as *mut u8, tail);
            }
            madvise(aligned_addr as *mut u8, len, MADV_HUGEPAGE);
        }
        let slot = REGION_COUNT.fetch_add(1, Ordering::Relaxed);
        if slot < MAX_REGIONS {
            REGION_LEN[slot].store(len, Ordering::Relaxed);
            REGION_ADDR[slot].store(aligned_addr, Ordering::Release);
        }
        (aligned_addr as *mut u8, len)
    }

    static SLAB_LOCK: AtomicUsize = AtomicUsize::new(0);
    static SLAB_CUR: AtomicPtr<u8> = AtomicPtr::new(ptr::null_mut());
    static SLAB_END: AtomicPtr<u8> = AtomicPtr::new(ptr::null_mut());

    #[inline]
    unsafe fn alloc_medium(size: usize, align: usize) -> *mut u8 {
        // 64 B so Vec storage is cache-line aligned for write-combining streaming stores.
        let align = align.max(64);
        while SLAB_LOCK.compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed).is_err() {
            core::hint::spin_loop();
        }
        let cur = SLAB_CUR.load(Ordering::Relaxed) as usize;
        let end = SLAB_END.load(Ordering::Relaxed) as usize;
        let aligned = (cur + align - 1) & !(align - 1);
        let next = aligned.saturating_add(size);
        let res = if cur != 0 && next <= end {
            SLAB_CUR.store(next as *mut u8, Ordering::Relaxed);
            aligned as *mut u8
        } else {
            let (p, len) = unsafe { map_huge_aligned(ARENA_SIZE) };
            if p.is_null() {
                ptr::null_mut()
            } else {
                let p_addr = p as usize;
                let a = (p_addr + align - 1) & !(align - 1);
                SLAB_CUR.store((a + size) as *mut u8, Ordering::Relaxed);
                SLAB_END.store((p_addr + len) as *mut u8, Ordering::Relaxed);
                a as *mut u8
            }
        };
        SLAB_LOCK.store(0, Ordering::Release);
        res
    }

    /// Serves allocations of 32 KiB and more from 2 MiB huge pages, which takes far fewer page
    /// faults. That memory is never reused or returned: the process is short-lived, and unmapping
    /// while other threads run stalls all of them.
    pub struct HugeBlocks;

    unsafe impl GlobalAlloc for HugeBlocks {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let size = layout.size();
            let align = layout.align();
            if size >= HUGE_PAGE && align <= HUGE_PAGE {
                let (p, _) = unsafe { map_huge_aligned(size) };
                return p;
            }
            if size >= MED_MIN && align <= HUGE_PAGE {
                return unsafe { alloc_medium(size, align) };
            }
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let size = layout.size();
            let align = layout.align();
            // Fresh mappings are zeroed by the kernel, and never recycled.
            if size >= MED_MIN && align <= HUGE_PAGE {
                return unsafe { self.alloc(layout) };
            }
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            let size = layout.size();
            let align = layout.align();
            if size >= MED_MIN && align <= HUGE_PAGE {
                return;
            }
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let old_size = layout.size();
            let align = layout.align();
            if old_size < MED_MIN && new_size < MED_MIN {
                return unsafe { System.realloc(ptr, layout, new_size) };
            }
            let Ok(new_layout) = Layout::from_size_align(new_size, align) else {
                return ptr::null_mut();
            };
            let new_ptr = unsafe { self.alloc(new_layout) };
            if !new_ptr.is_null() {
                unsafe {
                    ptr::copy_nonoverlapping(ptr, new_ptr, old_size.min(new_size));
                    self.dealloc(ptr, layout);
                }
            }
            new_ptr
        }
    }

    /// Drops the pages of every tracked mapping with MADV_DONTNEED, split across `threads`
    /// threads. Exit otherwise frees all of them on one core inside exit_mmap, which is still
    /// inside the timed window. Only called once all output is written and no other thread
    /// touches these mappings; MADV_DONTNEED holds mmap_lock for read, so the threads run in
    /// parallel, and nothing is unmapped.
    fn release_parallel(threads: usize) {
        let n = REGION_COUNT.load(Ordering::Acquire).min(MAX_REGIONS);
        let mut regions: Vec<(usize, usize)> = Vec::with_capacity(n);
        let mut total = 0usize;
        for i in 0..n {
            let a = REGION_ADDR[i].load(Ordering::Acquire);
            let l = REGION_LEN[i].load(Ordering::Relaxed);
            if a != 0 && l != 0 {
                regions.push((a, l));
                total += l;
            }
        }
        if threads < 2 || total < (256 << 20) {
            return;
        }
        // Cut the regions into `threads` contiguous shares of ~equal bytes, on 2 MiB boundaries.
        let share = ((total / threads) + HUGE_PAGE - 1) & !(HUGE_PAGE - 1);
        let mut parts: Vec<Vec<(usize, usize)>> = vec![Vec::new(); threads];
        let (mut t, mut used) = (0usize, 0usize);
        for &(a, l) in &regions {
            let mut off = 0;
            while off < l {
                let take = if t + 1 == threads { l - off } else { (l - off).min(share - used) };
                parts[t].push((a + off, take));
                off += take;
                used += take;
                if used == share && t + 1 < threads {
                    t += 1;
                    used = 0;
                }
            }
        }
        std::thread::scope(|s| {
            for part in &parts {
                s.spawn(move || {
                    for &(a, l) in part {
                        unsafe { madvise(a as *mut u8, l, MADV_DONTNEED) };
                    }
                });
            }
        });
    }

    pub fn exit_fast(threads: usize) -> ! {
        #[cfg(pgo_gen)]
        unsafe {
            unsafe extern "C" {
                fn __llvm_profile_write_file() -> i32;
            }
            __llvm_profile_write_file();
        }
        release_parallel(threads.min(64));
        unsafe { _exit(0) }
    }
}

#[cfg(target_os = "linux")]
#[global_allocator]
static ALLOCATOR: linux_sys::HugeBlocks = linux_sys::HugeBlocks;

/// Asks the kernel to start writing the file's dirty pages to disk, without waiting for it.
pub fn start_writeback(file: &File) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        unsafe extern "C" {
            fn sync_file_range(fd: i32, offset: i64, nbytes: i64, flags: u32) -> i32;
        }
        const SYNC_FILE_RANGE_WRITE: u32 = 2;
        // Only a hint, so a failure does not matter.
        unsafe { sync_file_range(file.as_raw_fd(), 0, 0, SYNC_FILE_RANGE_WRITE) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
}

/// Exits successfully without running destructors. All output must have been flushed.
pub fn fast_exit(threads: usize) -> ! {
    #[cfg(target_os = "linux")]
    linux_sys::exit_fast(threads);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = threads;
        std::process::exit(0);
    }
}
