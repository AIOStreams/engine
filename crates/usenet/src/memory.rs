//! Memory for article bytes, under one budget. Buffers are mapped straight from the OS
//! and kept for reuse while the engine is busy; `trim` gives the spare ones back, whatever
//! the allocator would have kept.

use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex, MutexGuard};

/// Buffer sizes are rounded up to this, so articles of a post share spare buffers.
const GRAIN: usize = 64 << 10;

/// A spare buffer is reused for a request up to this much smaller than it.
const REUSE_SLACK: usize = 4;

type Notify = Arc<dyn Fn() + Send + Sync>;

/// The article memory budget and its spare buffers; clones share them.
#[derive(Clone)]
pub struct Memory(Arc<Pool>);

struct Pool {
    budget: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    spare: BTreeMap<usize, Vec<Region>>,
    spare_bytes: usize,
    held: usize,
    /// A `try_take` failed since the last release, so the next release notifies.
    wanted: bool,
    notify: Option<Notify>,
}

impl Memory {
    pub fn new(budget: usize) -> Memory {
        Memory(Arc::new(Pool {
            budget,
            state: Mutex::new(State::default()),
        }))
    }

    pub fn budget(&self) -> usize {
        self.0.budget
    }

    /// Bytes in buffers handed out.
    pub fn held(&self) -> usize {
        self.0.lock().held
    }

    /// Bytes mapped: held plus spare.
    pub fn mapped(&self) -> usize {
        let state = self.0.lock();
        state.held + state.spare_bytes
    }

    /// Called, on whichever thread frees it, when memory a `try_take` lacked comes back.
    pub fn on_release(&self, notify: Notify) {
        self.0.lock().notify = Some(notify);
    }

    /// A buffer of at least `len` bytes, or `None` while that would exceed the budget.
    pub fn try_take(&self, len: usize) -> Option<Buffer> {
        let cap = round_up(len);
        let mut state = self.0.lock();
        if state.held + cap > self.0.budget && state.held > 0 {
            state.wanted = true;
            return None;
        }
        Some(self.0.clone().take(state, cap))
    }

    /// A buffer of at least `len` bytes whatever the budget, for the rare article
    /// larger than its declared size.
    pub fn take(&self, len: usize) -> Buffer {
        let state = self.0.lock();
        self.0.clone().take(state, round_up(len))
    }

    /// Unmaps every spare buffer.
    pub fn trim(&self) {
        let mut state = self.0.lock();
        let spare = std::mem::take(&mut state.spare);
        state.spare_bytes = 0;
        drop(state);
        for region in spare.into_values().flatten() {
            region.unmap();
        }
    }
}

impl Pool {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn take(self: Arc<Pool>, mut state: MutexGuard<'_, State>, cap: usize) -> Buffer {
        let reuse = state
            .spare
            .range(cap..=cap + cap / REUSE_SLACK)
            .next()
            .map(|(&c, _)| c);
        let region = match reuse {
            Some(c) => {
                let list = state.spare.get_mut(&c).expect("listed");
                let region = list.pop().expect("non-empty");
                if list.is_empty() {
                    state.spare.remove(&c);
                }
                state.spare_bytes -= c;
                state.held += c;
                region
            }
            None => {
                // Spare buffers of the wrong sizes go before the mapping grows past the budget.
                let mut dropped = Vec::new();
                while state.held + state.spare_bytes + cap > self.budget
                    && let Some(mut entry) = state.spare.last_entry()
                {
                    let region = entry.get_mut().pop().expect("non-empty");
                    if entry.get().is_empty() {
                        entry.remove();
                    }
                    state.spare_bytes -= region.cap;
                    dropped.push(region);
                }
                state.held += cap;
                drop(state);
                for region in dropped {
                    region.unmap();
                }
                Region::map(cap)
            }
        };
        Buffer {
            region,
            len: 0,
            pool: self,
        }
    }

    fn give_back(&self, region: Region) {
        let mut state = self.lock();
        state.held -= region.cap;
        state.spare_bytes += region.cap;
        state.spare.entry(region.cap).or_default().push(region);
        let notify = std::mem::take(&mut state.wanted)
            .then(|| state.notify.clone())
            .flatten();
        drop(state);
        if let Some(notify) = notify {
            notify();
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        for region in std::mem::take(&mut state.spare).into_values().flatten() {
            region.unmap();
        }
    }
}

fn round_up(len: usize) -> usize {
    len.max(1).div_ceil(GRAIN) * GRAIN
}

/// Bytes from a `Memory`, back to its spares when dropped. Everything up to the capacity
/// is initialised (mapped pages start zeroed), so `spare` can hand out any of it.
pub struct Buffer {
    region: Region,
    len: usize,
    pool: Arc<Pool>,
}

impl Buffer {
    pub fn capacity(&self) -> usize {
        self.region.cap
    }

    /// The bytes past the length, to write into before `commit`.
    pub fn spare(&mut self) -> &mut [u8] {
        let len = self.len;
        &mut self.region.bytes()[len..]
    }

    /// The bytes up to `end`, which may reach past the length into the spare capacity.
    pub fn up_to(&self, end: usize) -> Option<&[u8]> {
        // SAFETY: as for `deref`, over the initialised capacity.
        (end <= self.region.cap).then(|| unsafe { std::slice::from_raw_parts(self.region.ptr.as_ptr(), end) })
    }

    /// Adds `n` bytes written into `spare` to the length.
    pub fn commit(&mut self, n: usize) {
        assert!(self.len + n <= self.region.cap);
        self.len += n;
    }

    pub fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }

    /// Makes room for `additional` more bytes, moving to a bigger buffer outside the budget.
    pub fn reserve(&mut self, additional: usize) {
        if self.region.cap - self.len >= additional {
            return;
        }
        let state = self.pool.lock();
        let mut bigger = self.pool.clone().take(state, round_up(self.len + additional));
        bigger.region.bytes()[..self.len].copy_from_slice(&self[..]);
        bigger.len = self.len;
        std::mem::swap(self, &mut bigger);
    }
}

impl Deref for Buffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the region is mapped, owned by this buffer and initialised throughout.
        unsafe { std::slice::from_raw_parts(self.region.ptr.as_ptr(), self.len) }
    }
}

impl DerefMut for Buffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        let len = self.len;
        &mut self.region.bytes()[..len]
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let region = std::mem::replace(&mut self.region, Region::EMPTY);
        if region.cap > 0 {
            self.pool.give_back(region);
        }
    }
}

impl std::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Buffer({} of {})", self.len, self.region.cap)
    }
}

/// One mapping of whole pages.
struct Region {
    ptr: NonNull<u8>,
    cap: usize,
}

// SAFETY: a region is plain memory owned by one value at a time.
unsafe impl Send for Region {}
unsafe impl Sync for Region {}

impl Region {
    const EMPTY: Region = Region {
        ptr: NonNull::dangling(),
        cap: 0,
    };

    fn bytes(&mut self) -> &mut [u8] {
        // SAFETY: as for `Buffer::deref`; `&mut self` makes the borrow unique.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.cap) }
    }

    #[cfg(unix)]
    fn map(cap: usize) -> Region {
        // SAFETY: an anonymous private mapping with no address hint.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                cap,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            std::alloc::handle_alloc_error(layout(cap));
        }
        Region {
            ptr: NonNull::new(ptr.cast()).expect("mapped"),
            cap,
        }
    }

    #[cfg(unix)]
    fn unmap(self) {
        // SAFETY: the mapping made in `map`, unmapped once since `self` is consumed.
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.cap) };
    }

    #[cfg(windows)]
    fn map(cap: usize) -> Region {
        use windows_sys::Win32::System::Memory::{
            MEM_COMMIT, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc,
        };
        // SAFETY: a fresh committed allocation with no address hint.
        let ptr = unsafe {
            VirtualAlloc(
                std::ptr::null(),
                cap,
                MEM_RESERVE | MEM_COMMIT,
                PAGE_READWRITE,
            )
        };
        let Some(ptr) = NonNull::new(ptr.cast()) else {
            std::alloc::handle_alloc_error(layout(cap));
        };
        Region { ptr, cap }
    }

    #[cfg(windows)]
    fn unmap(self) {
        use windows_sys::Win32::System::Memory::{MEM_RELEASE, VirtualFree};
        // SAFETY: the allocation made in `map`, released once since `self` is consumed.
        unsafe { VirtualFree(self.ptr.as_ptr().cast(), 0, MEM_RELEASE) };
    }
}

fn layout(cap: usize) -> std::alloc::Layout {
    std::alloc::Layout::from_size_align(cap, 4096).expect("page layout")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_spares_and_trim() {
        let memory = Memory::new(4 * GRAIN);
        let mut a = memory.try_take(GRAIN + 1).expect("within budget");
        assert_eq!(a.capacity(), 2 * GRAIN);
        a.spare()[..3].copy_from_slice(b"abc");
        a.commit(3);
        let b = memory.try_take(GRAIN).expect("within budget");
        assert!(memory.try_take(2 * GRAIN).is_none());
        let woken = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = woken.clone();
        memory.on_release(Arc::new(move || flag.store(true, std::sync::atomic::Ordering::SeqCst)));
        drop(b);
        assert!(woken.load(std::sync::atomic::Ordering::SeqCst));
        // A grown buffer keeps its bytes and may pass the budget.
        a.reserve(4 * GRAIN);
        assert_eq!(&a[..], b"abc");
        assert!(memory.held() > memory.budget());
        drop(a);
        assert_eq!(memory.held(), 0);
        // Spares of 2 and 5 grains: the 5 is unmapped to keep the mapping in budget.
        let c = memory.try_take(GRAIN).expect("within budget");
        assert_eq!(memory.mapped(), 3 * GRAIN);
        drop(c);
        memory.trim();
        assert_eq!(memory.mapped(), 0);
    }
}
