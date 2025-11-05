use std::{sync::Arc, thread, time::Duration};

use anyhow::Result;

use rust_lgbm::exchanges::bitvavo::market::spawn_bitvavo_feed_atomic;
use rust_lgbm::structures::atomic_price::AtomicPriceState;

fn main() -> Result<()> {
    // Shared atomic state (bid/ask/size/timestamp)
    let state    = Arc::new(AtomicPriceState::default());

    // Market to subscribe to
    let market = "ETH-EUR".to_string();

    // Spawn the Bitvavo feed in its own thread
    spawn_bitvavo_feed_atomic(market.clone(), state.clone())?;
    println!("🚀 Bitvavo feed thread launched for {}", market);

    // Keep main alive & periodically print current state
    loop {
        thread::sleep(Duration::from_secs(5));

        let (bid, bid_sz, ask, ask_sz, ts) = state.snapshot();
        println!(
            "📊 [MAIN] Snapshot → bid {:.2} ({:.4}) / ask {:.2} ({:.4}) | ts {}",
            bid, bid_sz, ask, ask_sz, ts
        );
    }
}

