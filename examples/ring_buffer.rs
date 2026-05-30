use core::sync::atomic::{AtomicBool, Ordering};
use signal_hook::{consts::SIGINT, iterator::Signals};
use std::thread;
use std::time::Duration;
use tracing::{debug, info, warn};

use rt_buffers::ring_buffer::{Reader, SharedState, Writer};

#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct TelemetryData {
    pub timestamp: u64,
    pub payload: [u8; 120],
}

impl Default for TelemetryData {
    fn default() -> Self {
        Self {
            timestamp: 0,
            payload: [0u8; 120],
        }
    }
}

const RING_SIZE: usize = 16;

fn writer_thread(mut writer: Writer<'_, TelemetryData, RING_SIZE>, shutdown: &AtomicBool) {
    let mut count = 0u64;
    let mut last_skipped = 0usize;

    while !shutdown.load(Ordering::Relaxed) {
        count = count.wrapping_add(1);

        let frame = writer.get_write_buf_mut();
        frame.timestamp = count;

        debug!("Ring Writer: Pushing frame: {}", frame.timestamp);
        writer.push();

        {
            let current_skipped = writer.skipped_count();
            if current_skipped > last_skipped {
                warn!(
                    "Ring Writer: Skipped frames detected! New: {}, Total: {}",
                    current_skipped - last_skipped,
                    current_skipped
                );
                last_skipped = current_skipped;
            }
        }

        // Production jitter
        let sleep_ms = rand::random_range(5..=30);
        thread::sleep(Duration::from_millis(sleep_ms as u64));
    }
    info!("Ring Writer thread shutting down...");
}

fn reader_thread(mut reader: Reader<'_, TelemetryData, RING_SIZE>, shutdown: &AtomicBool) {
    let mut last_skipped = 0usize;

    while !shutdown.load(Ordering::Relaxed) {
        if let Some(guard) = reader.wait_and_pop_guard(Some(shutdown)) {
            let current_timestamp = guard.as_ref().timestamp;

            // Simulating slow reader
            let process_ms = rand::random_range(1..=10);
            thread::sleep(Duration::from_millis(process_ms as u64));

            if guard.was_overwritten() {
                warn!("Ring Reader: Frame overwritten! Skipping.");
                continue;
            }

            debug!("Ring Reader: Received frame: {}", current_timestamp);
        }

        {
            let current_skipped = reader.skipped_count();
            if current_skipped > last_skipped {
                warn!(
                    "Ring Reader: Skipped frames detected! New: {}, Total: {}",
                    current_skipped - last_skipped,
                    current_skipped
                );
                last_skipped = current_skipped;
            }
        }

        // Processing jitter
        let process_ms = rand::random_range(10..=40);
        thread::sleep(Duration::from_millis(process_ms as u64));
    }
    info!("Ring Reader thread shutting down...");
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("debug")),
        )
        .init();

    let shutdown = AtomicBool::new(false);
    let state = SharedState::new(TelemetryData::default());
    let mut signals = Signals::new([SIGINT]).expect("Error registering signal handler");

    thread::scope(|s| {
        let (writer, reader) = state.split().expect("Only one split allowed");

        s.spawn(|| reader_thread(reader, &shutdown));
        s.spawn(|| writer_thread(writer, &shutdown));

        if let Some(_sig) = signals.forever().next() {
            info!("Shutdown signal received...");
            shutdown.store(true, Ordering::SeqCst);
            state.notify_reader();
        }
    });

    info!("Main thread exiting cleanly.");
}
