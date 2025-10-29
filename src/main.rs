use anyhow::Result;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use dashmap::DashMap;
use dotenvy::dotenv;
use tracing_subscriber::EnvFilter;
use std::time::Instant;

use rust_lgbm::structures::atomic_price::{AtomicPriceState};
use rust_lgbm::structures::price_state::{PriceState};
use rust_lgbm::structures::{Strategy, AtomicFeatures,AtomicTheo};
use rust_lgbm::structures::orders::OrderBook;
use rust_lgbm::utils::{print_all_prices, check_orderbook};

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
    let strat    = Arc::new(Mutex::new(Strategy::new(UL.to_string())));
    let orders   = Arc::new(Mutex::new(OrderBook::default()));
    let spans    = vec![3, 30, 300, 3000];
    let fx_state = Arc::new(AtomicPriceState::default());
    let bv_state = Arc::new(AtomicPriceState::default());
    let perp_state = Arc::new(AtomicPriceState::default());
    let theo = Arc::new(AtomicTheo::new());

    // === 3️⃣ Define symbols ===
    let fx_symbol = "EURUSDT".to_string();
    let bv_UL = format!("{}-EUR", UL);
    let bin_symbol = vec![UL];


    // === 3️⃣ Connect to Bitvavo via SOCKS5 proxy ===
    println!("🚀 Connecting Bitvavo client...");
    init_bitvavo_client(strat.clone(), orders.clone()).await?;
    println!("✅ Bitvavo connected & authenticated");

    // === 7️⃣ Launch Bitvavo public ticker feed ===
    println!("🚀 Starting Bitvavo public feed...");
    tokio::spawn(spawn_bitvavo_feed_atomic(bv_UL.clone(), bv_state.clone()));
    println!("✅ Bitvavo public feed running");

    // === 5️⃣ Launch Binance Spot WS (atomic) ===
    println!("🚀 Starting Binance Spot WS (atomic) for {}", fx_symbol);
    spawn_binance_spot_ws_atomic(fx_symbol.clone(), fx_state.clone());

    use core_affinity::CoreId;

    let core_bin_book = CoreId { id: 3 };
    spawn_bookticker_with_drain("eth".to_string(), perp_state.clone(), core_bin_book);
    
    let core_bin_trades = CoreId { id: 3 }; // pick an available core

    // Spawn the pinned-core Trade WS for ETH
    spawn_binance_futures_trade_ws_pinned("ETH".to_string(),perp_state.clone(),fx_state.clone(),bv_state.clone(), spans.clone(),  theo.clone(), core_bin_trades,);
    
    // === 6️⃣ Launch Binance Futures WS ===
    println!("🚀 Starting Binance Futures WS...");

    // === 8️⃣ Periodic diagnostics ===
    {
        let strat_clone    = strat.clone();
        let orders_clone   = orders.clone();       
  
        tokio::spawn(async move {
            loop {

                let start = Instant::now();
                let (bid_px, bid_sz, ask_px, ask_sz, ts) = bv_state.snapshot();
                let duration = start.elapsed();
                println!("1 snapshots took {:?}", duration);
                println!(
                    "Snapshot → bid {:.2} ({:.4}) / ask {:.2} ({:.4}) | ts {}",
                    bid_px, bid_sz, ask_px, ask_sz, ts
                );

                let start = Instant::now();
                let (bid_px, bid_sz, ask_px, ask_sz, ts) = fx_state.snapshot();
                let duration = start.elapsed();
                println!("1 snapshots took {:?}", duration);
                println!(
                    "Snapshot → bid {:.5} ({:.4}) / ask {:.5} ({:.4}) | ts {}",
                    bid_px, bid_sz, ask_px, ask_sz, ts
                );

               

                tokio::time::sleep(Duration::from_secs(3)).await;
                //print_all_prices(state_clone.clone()).await;
                check_orderbook(orders_clone.clone()).await;
                //print_theos(&theo_map_clone);
                //print_pnl_stats(strat_clone.clone(), theo_map_clone.clone(), UL).await;


                // --- 🔥 Clean up filled/cancelled orders ---
                {
                    let mut ob = orders_clone.lock().await;
                    ob.cleanup_filled_and_cancelled();
                }
            }
        });
    }

    // === 9️⃣ Keep process alive ===
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}



