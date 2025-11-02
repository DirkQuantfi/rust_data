use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::time::UNIX_EPOCH;
use std::time::SystemTime;
use crate::structures::{strategy, PriceState,OrderBook};
use std::time::Instant;

use once_cell::sync::Lazy;
use tokio::runtime::Runtime;

/// 🌍 A global shared Tokio runtime for blocking async code
pub static RUNTIME: Lazy<Runtime> = Lazy::new(|| {
    Runtime::new().expect("❌ Failed to create Tokio runtime")
});


pub fn now_ms() -> i64 {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    duration.as_millis() as i64
}



