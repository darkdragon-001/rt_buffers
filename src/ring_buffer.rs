//! A high-performance, lock-free Single-Producer Single-Consumer (SPSC) ring buffer.
//!
//! This implementation provides a low-latency communication channel between a [`Writer`]
//! and a [`Reader`]. It is designed for real-time systems where allocation-free and
//! lock-free synchronization is critical.
//!
//! # Key Features
//! - **Lock-free**: Uses atomic operations for thread synchronization.
//! - **Overrun Detection**: Automatically detects when the reader has been lapped by the writer.
//! - **Metrics**: Optional tracking of skipped frames when the `metrics` feature is enabled.
//! - **Notification**: Efficient thread waking via Linux futexes when the `notify` feature is enabled.
//!
//! # Constraints
//! - The capacity `N` **must** be a power of two.
//!
//! # Example
//! ```
//! use rt_buffers::ring_buffer::SharedState;
//! let state = SharedState::<u32, 1024>::new(0);
//! let (writer, reader) = state.split().expect("Only one split allowed");
//! ```

use core::cell::UnsafeCell;
use core::convert::AsRef;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(feature = "notify")]
use core::sync::atomic::AtomicI32;

pub struct SharedState<T: Copy, const N: usize> {
    write_idx: AtomicUsize,
    buffer: [UnsafeCell<T>; N],
    is_split: AtomicBool,
    #[cfg(feature = "notify")]
    futex: AtomicI32,
    #[cfg(feature = "metrics")]
    skipped_count: AtomicUsize,
}

unsafe impl<T: Copy + Sync, const N: usize> Sync for SharedState<T, N> {}
unsafe impl<T: Copy + Send, const N: usize> Send for SharedState<T, N> {}

pub struct Writer<'a, T: Copy, const N: usize> {
    inner: &'a SharedState<T, N>,
}

pub struct Reader<'a, T: Copy, const N: usize> {
    inner: &'a SharedState<T, N>,
    read_idx: usize,
}

/// A RAII guard providing access to a specific slot in the ring buffer.
///
/// When the guard is dropped, it updates the [`Reader`]'s internal state.
/// If the writer lapped the reader while the guard was held, the reader's
/// index is automatically advanced to the latest available data.
pub struct SlotGuard<'a, 'b, T: Copy, const N: usize> {
    reader: &'b mut Reader<'a, T, N>,
    data_ref: &'a T,
    slot_idx: usize,
}

#[inline(always)]
fn check_lapped<const N: usize>(write_idx: usize, read_idx: usize) -> bool {
    // NOTE write_idx-read_idx==0 is already a lap:
    // While the writer might not yet have called push()
    // it might already have acquired the buffer via get_write_buf_mut()
    // and started writing into it.
    return write_idx.wrapping_sub(read_idx) >= N;
}

impl<'a, 'b, T: Copy, const N: usize> SlotGuard<'a, 'b, T, N> {
    pub fn was_overwritten(&self) -> bool {
        let current_write_idx = self.reader.inner.write_idx.load(Ordering::Acquire);
        check_lapped::<N>(current_write_idx, self.slot_idx)
    }

    #[inline(always)]
    pub fn try_copy(&self) -> Option<T> {
        let data = *self.data_ref;
        if self.was_overwritten() {
            None
        } else {
            Some(data)
        }
    }
}

impl<'a, 'b, T: Copy, const N: usize> AsRef<T> for SlotGuard<'a, 'b, T, N> {
    fn as_ref(&self) -> &T {
        self.data_ref
    }
}

impl<'a, 'b, T: Copy, const N: usize> Drop for SlotGuard<'a, 'b, T, N> {
    fn drop(&mut self) {
        let write_idx = self.reader.inner.write_idx.load(Ordering::Acquire);
        if check_lapped::<N>(write_idx, self.slot_idx) {
            self.reader.handle_lap(write_idx, self.slot_idx);
        } else {
            self.reader.read_idx = self.slot_idx.wrapping_add(1);
        }
    }
}

impl<T: Copy, const N: usize> SharedState<T, N> {
    pub const fn new(initial_val: T) -> Self {
        let raw_buffer = [initial_val; N];

        // We need to convert [T; N] to [UnsafeCell<T>; N]. Since UnsafeCell is
        // repr(transparent), they have identical layouts. We use a union to
        // perform a transmute in a generic context, as the compiler fails to
        // compare sizes when using core::mem::transmute in current Rust versions.
        #[repr(C)]
        union Transmuter<T: Copy, const N: usize> {
            from: core::mem::ManuallyDrop<[T; N]>,
            to: core::mem::ManuallyDrop<[UnsafeCell<T>; N]>,
        }

        let buffer = unsafe {
            core::mem::ManuallyDrop::into_inner(
                Transmuter {
                    from: core::mem::ManuallyDrop::new(raw_buffer),
                }
                .to,
            )
        };

        Self {
            write_idx: AtomicUsize::new(0),
            buffer,
            is_split: AtomicBool::new(false),
            #[cfg(feature = "notify")]
            futex: AtomicI32::new(0),
            #[cfg(feature = "metrics")]
            skipped_count: AtomicUsize::new(0),
        }
    }

    pub fn split(&self) -> Option<(Writer<'_, T, N>, Reader<'_, T, N>)> {
        if self.is_split.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some((
            Writer { inner: self },
            Reader {
                inner: self,
                read_idx: 0,
            },
        ))
    }

    #[cfg(feature = "notify")]
    pub fn notify_reader(&self) {
        self.futex.store(1, Ordering::Release);
        unsafe {
            #[cfg(target_os = "linux")]
            libc::syscall(libc::SYS_futex, self.futex.as_ptr(), libc::FUTEX_WAKE, 1);
            #[cfg(not(target_os = "linux"))]
            compile_error!(
                "The futex syscall is only available on Linux. Disable the notify feature to use busy-waiting."
            );
        }
    }
}

impl<'a, T: Copy, const N: usize> Writer<'a, T, N> {
    #[cfg(feature = "metrics")]
    pub fn skipped_count(&self) -> usize {
        self.inner.skipped_count.load(Ordering::Relaxed)
    }

    /// Returns a mutable reference to the next available write slot.
    #[inline(always)]
    pub fn get_write_buf_mut(&mut self) -> &mut T {
        let write_idx = self.inner.write_idx.load(Ordering::Relaxed);
        let idx = write_idx % N;
        unsafe { &mut *self.inner.buffer[idx].get() }
    }

    /// Commits the data written to the buffer and advances the write index.
    #[inline(always)]
    pub fn push(&self) {
        // SAFETY: In the single producer case,
        // the load-subtract-write sequence is **not** prone to TOCTOU races.
        let write_idx = self.inner.write_idx.load(Ordering::Relaxed);
        self.inner
            .write_idx
            .store(write_idx.wrapping_add(1), Ordering::Release);

        #[cfg(feature = "notify")]
        self.inner.notify_reader();
    }
}

impl<'a, T: Copy, const N: usize> Reader<'a, T, N> {
    #[cfg(feature = "metrics")]
    pub fn skipped_count(&mut self) -> usize {
        let write_idx = self.inner.write_idx.load(Ordering::Acquire);
        if check_lapped::<N>(write_idx, self.read_idx) {
            self.handle_lap(write_idx, self.read_idx);
        }

        self.inner.skipped_count.load(Ordering::Relaxed)
    }

    #[inline(always)]
    fn handle_lap(&mut self, write_idx: usize, previous_read_idx: usize) {
        let target_read_idx = write_idx.wrapping_sub(1);

        #[cfg(feature = "metrics")]
        {
            let skipped = target_read_idx.wrapping_sub(previous_read_idx);
            self.inner
                .skipped_count
                .fetch_add(skipped, Ordering::Relaxed);
        }

        self.read_idx = target_read_idx;
    }

    #[inline(always)]
    fn try_acquire(&mut self) -> bool {
        let write_idx = self.inner.write_idx.load(Ordering::Acquire);

        if self.read_idx == write_idx {
            return false;
        }

        if check_lapped::<N>(write_idx, self.read_idx) {
            self.handle_lap(write_idx, self.read_idx);
        }
        true
    }

    #[inline(always)]
    fn get_slot_guard<'b>(&'b mut self) -> SlotGuard<'a, 'b, T, N> {
        let slot_idx = self.read_idx;
        let idx = slot_idx % N;
        let data_ref = unsafe { &*self.inner.buffer[idx].get() };

        SlotGuard {
            reader: self,
            data_ref,
            slot_idx,
        }
    }

    /// Attempts to pop the next item from the ring buffer without blocking.
    /// Returns `Some(SlotGuard)` if data is available, or `None` if the buffer is empty.
    #[inline(always)]
    pub fn try_pop<'b>(&'b mut self) -> Option<SlotGuard<'a, 'b, T, N>> {
        if self.try_acquire() {
            Some(self.get_slot_guard())
        } else {
            None
        }
    }

    /// Blocks the reader thread until a new item is available.
    ///
    /// If `stop_signal` is provided and set to `true`, the operation is aborted.
    /// If the `notify` feature is enabled, this uses futexes to sleep efficiently.
    /// Otherwise, it performs a spin-loop.
    #[inline(always)]
    pub fn wait_and_pop_guard<'b>(
        &'b mut self,
        stop_signal: Option<&AtomicBool>,
    ) -> Option<SlotGuard<'a, 'b, T, N>> {
        loop {
            if let Some(stop) = stop_signal
                && stop.load(Ordering::Relaxed)
            {
                return None;
            }

            if self.try_acquire() {
                return Some(self.get_slot_guard());
            }

            #[cfg(feature = "notify")]
            {
                self.inner.futex.store(0, Ordering::Relaxed);
                unsafe {
                    #[cfg(target_os = "linux")]
                    libc::syscall(
                        libc::SYS_futex,
                        self.inner.futex.as_ptr(),
                        libc::FUTEX_WAIT,
                        0,
                        core::ptr::null::<libc::timespec>(),
                    );
                    #[cfg(not(target_os = "linux"))]
                    compile_error!(
                        "The futex syscall is only available on Linux. Disable the notify feature to use busy-waiting."
                    );
                }
            }
            #[cfg(not(feature = "notify"))]
            core::hint::spin_loop();
        }
    }

    /// Blocks the reader thread until a new item is available and returns a copy of the data.
    ///
    /// This method ensures data integrity by checking if the writer lapped the reader.
    /// If an overwrite is detected, it automatically retries.
    #[inline(always)]
    pub fn wait_and_pop_copy(&mut self, stop_signal: Option<&AtomicBool>) -> Option<T> {
        loop {
            match self.wait_and_pop_guard(stop_signal) {
                Some(guard) => {
                    if let Some(data) = guard.try_copy() {
                        return Some(data);
                    } else {
                        // lapped by the writer
                    }
                }
                None => return None, // aborted by stop_signal
            }
        }
    }
}

#[cfg(test)]
mod tests;
