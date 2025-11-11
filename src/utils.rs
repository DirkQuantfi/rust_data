use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::time::UNIX_EPOCH;
use std::time::SystemTime;
use crate::structures::{strategy, PriceState,OrderBook};
use std::time::Instant;

use once_cell::sync::Lazy;
use tokio::runtime::Runtime;
use chrono::Local;



/// 🌍 A global shared Tokio runtime for blocking async code
pub static RUNTIME: Lazy<Runtime> = Lazy::new(|| {
    Runtime::new().expect("❌ Failed to create Tokio runtime")
});


pub fn now_ms() -> i64 {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    duration.as_millis() as i64
}

#[inline(always)]
pub fn now_micro() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// Returns current local timestamp as a formatted string with microsecond precision.
pub fn ts() -> String {
    Local::now().format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}