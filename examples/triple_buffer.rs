use core::sync::atomic::{AtomicBool, Ordering};
use signal_hook::{consts::SIGINT, iterator::Signals};
use std::thread;
use std::time::Duration;
use tracing::{debug, info, warn};

use rt_buffers::triple_buffer::{Reader, SharedState, Writer};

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

fn writer_thread(mut writer: Writer<'_, TelemetryData>, shutdown: &AtomicBool) {
    let mut count = 0u64;
    let mut last_overwritten = 0u64;
    while !shutdown.load(Ordering::Relaxed) {
        count = count.wrapping_add(1);
        let frame = writer.get_write_buf_mut();
        frame.timestamp = count;

        debug!("Writer: Sending frame index update: {}", frame.timestamp);

        writer.swap();

        let current_overwritten = writer.overwritten_count();
        if current_overwritten > last_overwritten {
            warn!(
                "Writer: Overwritten frames detected! New: {}, Total: {}",
                current_overwritten.wrapping_sub(last_overwritten),
                current_overwritten
            );
            last_overwritten = current_overwritten;
        }

        // Production jitter
        let sleep_ms = rand::random_range(5..=50);
        thread::sleep(Duration::from_millis(sleep_ms as u64));
    }
    info!("Writer thread shutting down...");
}

fn reader_thread(mut reader: Reader<'_, TelemetryData>, shutdown: &AtomicBool) {
    let mut last_overwritten = 0u64;
    while !shutdown.load(Ordering::Relaxed) {
        if let Some(frame) = reader.wait_and_read(Some(shutdown)) {
            debug!("Reader: Received frame index update: {}", frame.timestamp);
        }

        let current_overwritten = reader.overwritten_count();
        if current_overwritten > last_overwritten {
            warn!(
                "Reader: Overwritten frames detected! New: {}, Total: {}",
                current_overwritten.wrapping_sub(last_overwritten),
                current_overwritten
            );
            last_overwritten = current_overwritten;
        }

        // Production jitter
        let process_ms = rand::random_range(5..=50);
        thread::sleep(Duration::from_millis(process_ms as u64));
    }
    info!("Reader thread shutting down...");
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
            info!("Shutdown signal received via signal-hook...");
            shutdown.store(true, Ordering::SeqCst);
            state.notify_reader();
        }
    });

    info!("Main thread exiting cleanly.");
}
