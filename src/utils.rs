use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::time::UNIX_EPOCH;
use std::time::SystemTime;
use crate::structures::{Strategy, PriceState, Features};



pub async fn print_all_prices(state: Arc<Mutex<HashMap<String, PriceState>>>) {
    let map = state.lock().await;
    println!("------ Latest Prices & Trades ------");
    for (key, ps) in map.iter() {
        if let Some((bid, bid_sz, ask, ask_sz, ts)) = ps.last_book() {
            print!(
                "[{}] 🟢 bid={:.4} ({:.3}) | 🔴 ask={:.4} ({:.3}) | ts={} ",
                key, bid, bid_sz, ask, ask_sz, ts
            );
        } else {
            print!("[{}] (no book data) ", key);
        }

        if let Some((price, qty, side, tts)) = ps.last_trade() {
            println!("| 💥 trade: {} {:.4} @ {:.4} (ts={})", side, qty, price, tts);
        } else {
            println!("| (no trades yet)");
        }
    }
    println!("------------------------------------");
}

pub async fn print_strategy(strat: Arc<Mutex<Strategy>>) {
    let strat = strat.lock().await;
    println!("------ Strategy ------");
    println!("{:#?}", *strat); // Pretty-prints all fields
    println!("----------------------");
}

pub fn now_ms() -> i64 {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    duration.as_millis() as i64
}


/// Prints a live summary of the latest EWM-based features.
pub async fn print_all_features(features: Arc<Mutex<HashMap<String, Features>>>) {
    let map = features.lock().await;
    if map.is_empty() {
        println!("(no features yet)\n");
        return;
    }

    println!("------ Live EWM / Ratio / Price Features ------");
    for (sym, feat) in map.iter() {
        println!("[{}]", sym);

        // Print a compact subset of key features
        for (key, value) in feat.values.iter().take(10) {
            println!("   {:<40} {:.6}", key, value);
        }

        let count = feat.values.len();
        if count > 10 {
            println!("   ... ({} total features)", count);
        }
        println!("----------------------------------------------");
    }
}