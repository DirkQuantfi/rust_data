use anyhow::Result;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use dashmap::DashMap;
use dotenvy::dotenv;
use tracing_subscriber::EnvFilter;
use std::time::Instant;

use rust_lgbm::structures::atomic_price::{AtomicPriceState};
use rust_lgbm::structures::price_state::{PriceState};
use rust_lgbm::structures::{AtomicStrategy, AtomicFeatures,AtomicTheo};
use rust_lgbm::structures::orders::OrderBook;


use rust_lgbm::exchanges::bitvavo::client::{init_bitvavo_client, BV_WS_CLIENT};
use rust_lgbm::exchanges::bitvavo::market::{spawn_bitvavo_feed_atomic};
use rust_lgbm::exchanges::binance::perp::trades::spawn_binance_futures_trade_ws_pinned;
use rust_lgbm::exchanges::binance::perp::{spawn_bookticker_with_drain};
use rust_lgbm::exchanges::binance::spot::spawn_binance_spot_ws_atomic;

#[tokio::main]
async fn main() -> Result<()> {
    const UL: &str = "ETH";

    // === 1️⃣ Load env + setup logging ===
    dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    // === 2️⃣ Create shared state BEFORE Bitvavo init ===
    let strat       = Arc::new(AtomicStrategy::new(UL));
    let orders      = Arc::new(OrderBook::new());
    let spans       = vec![3, 30, 300, 3000];
    let fx_state    = Arc::new(AtomicPriceState::default());
    let bv_state    = Arc::new(AtomicPriceState::default());
    let perp_state  = Arc::new(AtomicPriceState::default());
    let spot_state  = Arc::new(AtomicPriceState::default());
    let theo        = Arc::new(AtomicTheo::new());

    // === 3️⃣ Define symbols ===
    let fx_symbol   = "EURUSDT".to_string();
    let bv_UL       = format!("{}-EUR", UL);
    let bin_symbol  = vec![UL];


    // === 3️⃣ Connect to Bitvavo via SOCKS5 proxy ===
    println!("🚀 Connecting Bitvavo client...");
    init_bitvavo_client(strat.clone(), orders.clone()).await?;
    println!("✅ Bitvavo connected & authenticated");

    // === 7️⃣ Launch Bitvavo public ticker feed ===
    println!("🚀 Starting Bitvavo public feed...");
    spawn_bitvavo_feed_atomic(bv_UL.clone(), bv_state.clone());
    println!("✅ Bitvavo public feed running");

    // === 5️⃣ Launch Binance Spot WS (atomic) ===
    println!("🚀 Starting Binance Spot WS (atomic) for {}", fx_symbol);
    spawn_binance_spot_ws_atomic(fx_symbol.clone(), fx_state.clone());

    use core_affinity::CoreId;

    let core_bin_book = CoreId { id: 1 };
    spawn_bookticker_with_drain("eth".to_string(), perp_state.clone(), core_bin_book);
    
    let core_bin_trades = CoreId { id: 1 }; // pick an available core

    spawn_binance_futures_trade_ws_pinned("ETH".to_string(), perp_state.clone(), fx_state.clone(), bv_state.clone(), spans.clone(), theo.clone(), strat.clone(), orders.clone());

    // === 6️⃣ Launch Binance Futures WS ===
    println!("🚀 Starting Binance Futures WS...");

    // === 8️⃣ Periodic diagnostics ===
    {
        let strat_clone    = strat.clone();
        let orders_clone   = orders.clone();       
  
        tokio::spawn(async move {
            loop {

                perp_state.print_snapshot();
                bv_state.print_snapshot();
                mid=bv_state.mid();
                strat.update_price(mid);
                fx_state.print_snapshot();
                orders.print();
                orders.cleanup_filled_and_cancelled();
                strat.log_trade_stats();
                tokio::time::sleep(Duration::from_secs(1)).await;
     
                // --- 🔥 Clean up filled/cancelled orders ---
                {
                    //let mut ob = orders_clone.lock().await;
                    //ob.cleanup_filled_and_cancelled();
                }
            }
        });
    }

    // === 9️⃣ Keep process alive ===
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}



