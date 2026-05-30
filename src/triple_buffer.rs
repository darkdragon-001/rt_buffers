//! A high-performance, lock-free triple buffering implementation.
//!
//! This crate provides a mechanism for a single producer ([Writer]) to send data to a single
//! consumer ([Reader]) without locking. It uses a triple buffering technique to ensure that
//! the writer and reader can work concurrently on different buffers.
//!
//! Writes always succeed and override previous data if not read fast enough. This ensures that
//! a read operation always gets the latest data.
//!
//! The "notify" feature allows to notify/wake a non-real-time thread for available data.
//! Since the real-time thread usually executes at a fixed frequency loop, this only makes sense
//! if the reader runs in a non-real-time thread (while the writer is in a real-time thread).
//!
//! # Key Features
//!
//! - **Lock-free**: Synchronization is achieved using atomic operations.
//! - **Allocation-free**: After the initial creation of [`SharedState`], no further heap
//!   allocations or deallocations occur.
//! - **Low latency**: Supports thread parking/unparking for efficient signaling when the `std`
//!   feature is enabled.
//! - **no_std compatible**: The core logic is `no_std`. Thread parking requires `std`.
//!
//! # Example
//! ```
//! use rt_buffers::triple_buffer::SharedState;
//! let state = SharedState::<u32>::new(0);
//! let (writer, reader) = state.split().expect("Only one split allowed");
//! ```

use core::cell::UnsafeCell;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};

#[cfg(feature = "notify")]
use core::sync::atomic::AtomicI32;
#[cfg(feature = "metrics")]
use core::sync::atomic::AtomicU64;

#[repr(C)]
pub struct SharedState<T: Copy> {
    buffers: [UnsafeCell<T>; 3],
    shared_idx: AtomicU8,
    has_data: AtomicBool,
    is_split: AtomicBool,
    #[cfg(feature = "notify")]
    futex: AtomicI32,
    #[cfg(feature = "metrics")]
    overwritten_count: AtomicU64,
}

unsafe impl<T: Copy + Sync> Sync for SharedState<T> {}
unsafe impl<T: Copy + Send> Send for SharedState<T> {}

pub struct Writer<'a, T: Copy> {
    inner: &'a SharedState<T>,
    local_idx: u8,
}

pub struct Reader<'a, T: Copy> {
    inner: &'a SharedState<T>,
    local_idx: u8,
}

impl<T: Copy> SharedState<T> {
    pub const fn new(initial: T) -> Self {
        Self {
            buffers: [
                UnsafeCell::new(initial),
                UnsafeCell::new(initial),
                UnsafeCell::new(initial),
            ],
            shared_idx: AtomicU8::new(0),
            has_data: AtomicBool::new(false),
            is_split: AtomicBool::new(false),
            #[cfg(feature = "notify")]
            futex: AtomicI32::new(0),
            #[cfg(feature = "metrics")]
            overwritten_count: AtomicU64::new(0),
        }
    }

    pub fn split(&self) -> Option<(Writer<'_, T>, Reader<'_, T>)> {
        if self.is_split.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some((
            Writer {
                inner: self,
                local_idx: 1,
            },
            Reader {
                inner: self,
                local_idx: 2,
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

impl<'a, T: Copy> Writer<'a, T> {
    /// Return a mutable reference to the current write buffer
    #[inline(always)]
    pub fn get_write_buf_mut(&mut self) -> &mut T {
        unsafe { &mut *self.inner.buffers[self.local_idx as usize].get() }
    }

    /// Returns the number of unread elements that were overwritten.
    #[inline(always)]
    #[cfg(feature = "metrics")]
    pub fn overwritten_count(&self) -> u64 {
        self.inner.overwritten_count.load(Ordering::Relaxed)
    }

    /// Publish data and swaps buffers
    #[inline(always)]
    pub fn swap(&mut self) {
        let old_shared = self
            .inner
            .shared_idx
            .swap(self.local_idx, Ordering::Release);
        self.local_idx = old_shared;

        #[cfg(feature = "metrics")]
        {
            if self.inner.has_data.swap(true, Ordering::AcqRel) {
                self.inner.overwritten_count.fetch_add(1, Ordering::Relaxed);
            }
        }
        #[cfg(not(feature = "metrics"))]
        self.inner.has_data.store(true, Ordering::Release);

        #[cfg(feature = "notify")]
        self.inner.notify_reader();
    }
}

impl<'a, T: Copy> Reader<'a, T> {
    #[inline(always)]
    #[cfg(feature = "metrics")]
    pub fn overwritten_count(&self) -> u64 {
        self.inner.overwritten_count.load(Ordering::Relaxed)
    }

    #[inline(always)]
    fn try_acquire(&mut self) -> bool {
        if self.inner.has_data.swap(false, Ordering::Acquire) {
            let fresh_idx = self
                .inner
                .shared_idx
                .swap(self.local_idx, Ordering::Acquire);
            self.local_idx = fresh_idx;
            true
        } else {
            false
        }
    }

    #[inline(always)]
    fn get_read_buf(&self) -> &T {
        unsafe { &*self.inner.buffers[self.local_idx as usize].get() }
    }

    /// Attempt to read the latest data if available.
    /// Returns `Some(&T)` if a new frame was acquired, `None` otherwise.
    #[inline(always)]
    pub fn try_read(&mut self) -> Option<&T> {
        if self.try_acquire() {
            Some(self.get_read_buf())
        } else {
            None
        }
    }

    /// Blocks the reader thread until a new frame is fully committed by the writer.
    ///
    /// If the `std` feature is enabled, this uses `thread::park()` for efficient signaling.
    /// In `no_std` environments, this falls write to active polling with `core::hint::spin_loop()`.
    ///
    /// Returns `Some(&T)` when data is ready, or `None` if the `stop_signal` was triggered.
    #[inline(always)]
    pub fn wait_and_read(&mut self, stop_signal: Option<&AtomicBool>) -> Option<&T> {
        loop {
            if self.try_acquire() {
                return Some(self.get_read_buf());
            }

            if let Some(stop) = stop_signal
                && stop.load(Ordering::Relaxed)
            {
                return None;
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
}

#[cfg(test)]
mod tests;
