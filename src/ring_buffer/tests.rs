extern crate std;

use crate::ring_buffer::SharedState;
use assert_no_alloc::assert_no_alloc;
use core::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct TestData {
    pub index: u64,
}


const RING_SIZE: usize = 5;

#[test]
fn test_reader_waits_for_slow_writer() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    let reader_ready = AtomicBool::new(false);

    thread::scope(|s| {
        let reader_handle = s.spawn(|| {
            assert_no_alloc(|| {
                reader_ready.store(true, Ordering::SeqCst);

                let start = Instant::now();
                let result = reader.wait_and_pop_guard(None);
                let elapsed = start.elapsed();

                let guard =
                    result.expect("Reader should have successfully read data after waiting");
                let frame = guard.as_ref();

                assert!(
                    elapsed >= Duration::from_millis(150),
                    "Reader should have been blocked for a measurable duration"
                );
                assert_eq!(frame.index, 101, "Should receive the first value written");
            });
        });

        while !reader_ready.load(Ordering::SeqCst) {
            thread::yield_now();
        }

        assert_no_alloc(|| {
            thread::sleep(Duration::from_millis(200)); // Simulate slow writer

            let frame = writer.get_write_buf_mut();
            frame.index = 101;
            writer.push();
        });

        reader_handle.join().expect("Reader thread panicked");
    });
}

#[test]
fn test_writer_laps_slow_reader() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    let mut result = 0u64;
    assert_no_alloc(|| {
        for i in 1..=RING_SIZE {
            writer.get_write_buf_mut().index = i as u64;
            writer.push();
        }

        let guard = reader.try_pop().expect("Reader should have access to data");
        result = guard.as_ref().index;
    });
    assert_eq!(
        result,
        RING_SIZE as u64,
        "Reader should have jumped to the latest data because it was lapped"
    );
}

#[test]
fn test_overrun_during_processing() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData { index: 0 });
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    writer.get_write_buf_mut().index = 1;
    writer.push();

    {
        let guard = reader.try_pop().expect("Should have data");
        assert_eq!(guard.as_ref().index, 1);
        assert!(!guard.was_overwritten());
        assert_eq!(guard.try_copy().expect("Should have data").index, guard.as_ref().index);

        for i in 2..=RING_SIZE {
            writer.get_write_buf_mut().index = i as u64;
            assert_eq!(guard.as_ref().index, 1);
            assert_eq!(guard.try_copy().expect("Should have data").index, guard.as_ref().index);
            writer.push();
        }

        assert!(guard.was_overwritten());
        assert!(guard.try_copy().is_none());

        // This demonstrates why one always has to check was_overwritten() in combination with as_ref().
        // If you can afford the additional copy, try_copy() is the safe alternative.
        writer.get_write_buf_mut().index = (RING_SIZE + 1) as u64;
        assert_ne!(guard.as_ref().index, 1);
    }

    let guard2 = reader.try_pop().expect("Should have data");
    assert_eq!(guard2.try_copy().expect("Should have data").index, RING_SIZE as u64);
}

#[test]
fn test_no_std_logic() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    assert_no_alloc(|| {
        assert!(reader.try_pop().is_none());

        writer.get_write_buf_mut().index = 20;
        writer.push();

        let res = reader.try_pop();
        assert!(res.is_some());
        assert_eq!(res.unwrap().as_ref().index, 20);

        writer.get_write_buf_mut().index = 30;
        writer.push();
        writer.get_write_buf_mut().index = 40;
        writer.push();

        assert_eq!(reader.try_pop().unwrap().as_ref().index, 30);
        assert_eq!(reader.try_pop().unwrap().as_ref().index, 40);
        assert!(reader.try_pop().is_none());
    });
}

#[test]
#[cfg(unix)]
fn test_multiprocess_shared_memory() {
    use nix::sys::mman::{MapFlags, ProtFlags, mmap_anonymous, munmap};
    use nix::sys::wait::{WaitStatus, waitpid};
    use nix::unistd::{ForkResult, fork};
    use std::num::NonZeroUsize;
    use std::{process, ptr};

    let size = std::mem::size_of::<SharedState<TestData, RING_SIZE>>();
    let length = NonZeroUsize::new(size).expect("Size must be non-zero");

    let addr = unsafe {
        mmap_anonymous(
            None,
            length,
            ProtFlags::PROT_READ | ProtFlags::PROT_WRITE,
            MapFlags::MAP_SHARED,
        )
    }
    .expect("Failed to mmap shared memory");

    let state_ptr = addr.as_ptr() as *mut SharedState<TestData, RING_SIZE>;
    let (mut writer, mut reader) = unsafe {
        ptr::write(state_ptr, SharedState::new(TestData::default()));
        (*state_ptr).split().expect("Only one split allowed")
    };

    match unsafe { fork() }.expect("Fork failed") {
        ForkResult::Child => {
            let mut success = false;
            for _ in 0..100 {
                if let Some(guard) = reader.try_pop()
                    && guard.as_ref().index == 4242 {
                        success = true;
                        break;
                    }
                thread::sleep(Duration::from_millis(5));
            }
            process::exit(if success { 0 } else { 1 });
        }
        ForkResult::Parent { child } => {
            assert_no_alloc(|| {
                let frame = writer.get_write_buf_mut();
                frame.index = 4242;
                writer.push();
            });

            match waitpid(Some(child), None).expect("Wait failed") {
                WaitStatus::Exited(_, code) => {
                    assert_eq!(code, 0, "Child process failed to verify data");
                }
                status => panic!("Child exited with unexpected status: {:?}", status),
            }
            unsafe { munmap(addr, size) }.expect("Failed to munmap");
        }
    }
}

#[test]
#[cfg(feature = "metrics")]
fn test_skipped_metrics() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    for i in 0..RING_SIZE {
        assert_eq!(reader.skipped_count(), 0);
        writer.get_write_buf_mut().index = i as u64;
        writer.push();
    }
    assert_eq!(reader.skipped_count(), RING_SIZE-1);

    writer.get_write_buf_mut().index = RING_SIZE as u64;
    writer.push();
    assert_eq!(reader.skipped_count(), RING_SIZE-1);

    assert!(reader.try_pop().is_some());
}

#[test]
fn test_wait_and_pop_copy() {
    let state = SharedState::<TestData, RING_SIZE>::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    thread::scope(|s| {
        s.spawn(|| {
            thread::sleep(Duration::from_millis(50));
            writer.get_write_buf_mut().index = 77;
            writer.push();
        });

        let data = reader
            .wait_and_pop_copy(None)
            .expect("Should receive the written data");
        assert_eq!(data.index, 77);
    });
}
