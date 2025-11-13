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
use rust_lgbm::exchanges::binance::spot::spawn_binance_spot_sync;
use rust_lgbm::exchanges::binance::spot::trades::spawn_binance_spot_and_fut_sync;


#[tokio::main]
async fn main() -> Result<()> {
    const ul: &str = "ETH";

    // === 1️⃣ Load env + setup logging ===
    dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    // === 2️⃣ Create shared state BEFORE Bitvavo init ===
    let strat       = Arc::new(AtomicStrategy::new(ul));
    let orders      = Arc::new(OrderBook::new());
    let spans       = vec![10, 100, 1000];
    let fx_state    = Arc::new(AtomicPriceState::default());
    let bv_state    = Arc::new(AtomicPriceState::default());
    let perp_state  = Arc::new(AtomicPriceState::default());
    let spot_state  = Arc::new(AtomicPriceState::default());
    let theo        = Arc::new(AtomicTheo::new());

    // === 3️⃣ Define symbols ===
    let fx_symbol   = "EURUSDT".to_string();
    let bv_symbol       = format!("{}-EUR", ul);
    let perp_symbol  = vec![ul];
    let spot_symbol   = format!("{}USDT", ul);


    // === 3️⃣ Connect to Bitvavo via SOCKS5 proxy ===
    println!("🚀 Connecting Bitvavo client...");
    init_bitvavo_client(strat.clone(), orders.clone()).await?;
    println!("✅ Bitvavo connected & authenticated");

    // === 7️⃣ Launch Bitvavo public ticker feed ===
    spawn_bitvavo_feed_atomic(bv_symbol.clone(), bv_state.clone());
  
    // === 5️⃣ Launch Binance Spot WS (atomic) ===
    println!("🚀 Starting Binance Spot WS for {} and {}", fx_symbol,spot_symbol);
    spawn_binance_spot_sync(fx_symbol.clone(), fx_state.clone());
    spawn_binance_spot_sync(spot_symbol.clone(), spot_state.clone());
    
    use core_affinity::CoreId;

    let core_bin_book = CoreId { id: 1 };
    spawn_bookticker_with_drain("eth".to_string(), perp_state.clone(), core_bin_book);
    
    let core_bin_trades = CoreId { id: 1 }; // pick an available core

    // 🧠 Start unified Spot + Futures threads with shared inference
    spawn_binance_spot_and_fut_sync(ul.to_string(), spot_state.clone(),fx_state.clone(),perp_state.clone(), bv_state.clone(),spans.clone(), theo.clone(), strat.clone(), orders.clone(), );
    println!("🚀 Binance Spot+Futures inference module launched for ETH");    

    // === 8️⃣ Periodic diagnostics ===
    {
        let strat_clone    = strat.clone();
        let orders_clone   = orders.clone();       
  
        tokio::spawn(async move {
            loop {
                let spot_state = spot_state.clone();  // e.g. ETH/USDT
                let fx_state = fx_state.clone();      // e.g. USDT/EUR
                strat.update_mark_price(&spot_state, &fx_state);
                spot_state.print_snapshot();
                perp_state.print_snapshot();
                bv_state.print_snapshot();
               
                fx_state.print_snapshot();
                
                orders.print();
                
                orders.cleanup_filled_and_cancelled();
                orders.cleanup_stale_orders(1000);
                strat.log_trade_stats();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    // === 9️⃣ Keep process alive ===
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}



