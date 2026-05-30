extern crate std;

use crate::triple_buffer::SharedState;
use assert_no_alloc::assert_no_alloc;
use core::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct TestData {
    pub index: u64,
}

#[test]
fn test_reader_waits_for_slow_writer() {
    let state = SharedState::new(TestData { index: 0 });
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    let reader_ready = AtomicBool::new(false);

    thread::scope(|s| {
        let reader_handle = s.spawn(|| {
            assert_no_alloc(|| {
                reader_ready.store(true, Ordering::SeqCst);

                let start = Instant::now();
                let result = reader.wait_and_read(None);
                let elapsed = start.elapsed();

                let frame =
                    result.expect("Reader should have successfully read data after waiting");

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
            writer.swap();
        });

        reader_handle.join().expect("Reader thread panicked");
    });
}

#[test]
fn test_writer_overwrites_slow_reader() {
    let state = SharedState::new(TestData { index: 0 });
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    assert_no_alloc(|| {
        for i in 201..=203 {
            writer.get_write_buf_mut().index = i;
            writer.swap();
        }

        let frame = reader
            .wait_and_read(None)
            .expect("Reader should have immediate access to the pending data");

        assert_eq!(
            frame.index, 203,
            "Reader should have received the latest value (203), skipping intermediate updates"
        );
    });
}

#[test]
fn test_no_std_logic() {
    let state = SharedState::new(TestData { index: 10 });
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    assert_no_alloc(|| {
        assert!(reader.try_read().is_none());

        writer.get_write_buf_mut().index = 20;
        writer.swap();

        let res = reader.try_read();
        assert!(res.is_some());
        assert_eq!(res.unwrap().index, 20);

        writer.get_write_buf_mut().index = 30;
        writer.swap();
        writer.get_write_buf_mut().index = 40;
        writer.swap();

        let res2 = reader.try_read();
        assert!(res2.is_some());
        assert_eq!(res2.unwrap().index, 40);

        assert!(reader.try_read().is_none());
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

    let size = std::mem::size_of::<SharedState<TestData>>();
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

    let state_ptr = addr.as_ptr() as *mut SharedState<TestData>;
    let (mut writer, mut reader) = unsafe {
        ptr::write(state_ptr, SharedState::new(TestData { index: 0 }));
        (*state_ptr).split().expect("Only one split allowed")
    };

    match unsafe { fork() }.expect("Fork failed") {
        ForkResult::Child => {
            // --- Child Process (Reader) ---
            let mut success = false;
            for _ in 0..100 {
                if let Some(frame) = reader.try_read()
                    && frame.index == 4242
                {
                    success = true;
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }

            process::exit(if success { 0 } else { 1 });
        }
        ForkResult::Parent { child } => {
            // --- Parent Process (Writer) ---
            assert_no_alloc(|| {
                let frame = writer.get_write_buf_mut();
                frame.index = 4242;
                writer.swap();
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
fn test_overwritten_metrics() {
    let state = SharedState::new(TestData::default());
    let (mut writer, mut reader) = state.split().expect("Only one split allowed");

    writer.get_write_buf_mut().index = 1;
    writer.swap();
    assert_eq!(writer.overwritten_count(), 0);

    writer.get_write_buf_mut().index = 2;
    writer.swap();
    assert_eq!(writer.overwritten_count(), 1);

    writer.get_write_buf_mut().index = 3;
    writer.swap();
    assert_eq!(writer.overwritten_count(), 2);

    let frame = reader.try_read().expect("Should have data");
    assert_eq!(frame.index, 3);
    assert_eq!(reader.overwritten_count(), 2);

    writer.get_write_buf_mut().index = 4;
    writer.swap();
    assert_eq!(writer.overwritten_count(), 2);
}
