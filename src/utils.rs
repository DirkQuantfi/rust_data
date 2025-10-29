use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::time::UNIX_EPOCH;
use std::time::SystemTime;
use crate::structures::{Strategy, PriceState,OrderBook};
use std::time::Instant;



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


/// 🧹 Check local orderbook:
/// - Prints all current open orders
/// - Flags any "PENDING NEW" orders older than 1 second
/// - Automatically removes stale ones
pub async fn check_orderbook(orders: Arc<Mutex<OrderBook>>) {
    let mut orders = orders.lock().await;
    let now = Instant::now();

    println!("------ 📘 Checking OrderBook ------");

    // Collect IDs of stale orders to remove after iteration
    let stale_ids: Vec<String> = orders
        .orders
        .iter()
        .filter_map(|(id, o)| {
            let age = o.created_at.elapsed().as_secs_f64();
            if o.status == "PENDING NEW" && age > 1.0 {
                Some(id.clone())
            } else {
                None
            }
        })
        .collect();

    // Print orders
    for (id, o) in &orders.orders {
        let age = o.created_at.elapsed().as_secs_f64();
        let warning = if o.status == "PENDING NEW" && age > 1.0 {
            "⚠️ STALE (>1s)"
        } else {
            ""
        };

        println!(
            "🧾 ID={} | {} {} @ {:.4} (qty={:.4}) | status={} {}",
            id, o.side, o.symbol, o.price, o.qty, o.status, warning
        );
    }

    // Remove stale orders
    for id in stale_ids {
        if let Some(o) = orders.orders.remove(&id) {
            println!(
                "🗑️  [{}] Removed stale order {} ({}) — pending >1s",
                o.symbol, id, o.side
            );
        }
    }

    println!("------------------------------------");
}



pub fn now_ms() -> i64 {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    duration.as_millis() as i64
}



