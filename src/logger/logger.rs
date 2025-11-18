use std::{
    fs::OpenOptions,
    io::Write,
    thread,
    time::{Duration, Instant},
};

use core_affinity::CoreId;
use crossbeam::channel::{unbounded, Receiver, Sender};

/// What the logger receives
#[derive(Clone)]
pub struct LogLine(pub String);

/// Create a global async logger.
/// Returns a `Sender<LogLine>` that all modules can use.
pub fn spawn_async_logger() -> Sender<LogLine> {
    let (tx, rx) = unbounded::<LogLine>();

    // ----------------------------
    // Determine logger core (ENV)
    // ----------------------------
    let logger_core = std::env::var("LOGGER_CORE")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .map(|id| CoreId { id })
        .unwrap();

    println!("🧵 Logger pinned to core {}", logger_core.id);

    thread::spawn(move || {
        core_affinity::set_for_current(logger_core);
        run_logger_thread(rx);
    });

    tx
}

/// Background logger thread: very fast batch writes
fn run_logger_thread(rx: Receiver<LogLine>) {
    let flush_interval = Duration::from_millis(5);
    let mut last_flush = Instant::now();

    let mut buffer = String::with_capacity(1024 * 64); // 64 KB batch

    loop {
        // Non-blocking read
        match rx.try_recv() {
            Ok(LogLine(line)) => {
                buffer.push_str(&line);
            }
            Err(_) => {
                // No messages in queue
                thread::sleep(Duration::from_micros(200));
            }
        }

        // Periodically flush
        if last_flush.elapsed() >= flush_interval {
            if !buffer.is_empty() {
                flush_buffer(&mut buffer);
            }
            last_flush = Instant::now();
        }
    }
}

fn flush_buffer(buf: &mut String) {
    if buf.is_empty() {
        return;
    }

    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open("trade_log.csv")
    {
        let _ = file.write_all(buf.as_bytes());
    }

    buf.clear();
}
