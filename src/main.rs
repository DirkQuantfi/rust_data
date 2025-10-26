use anyhow::Result;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use dashmap::DashMap;
use dotenvy::dotenv;
use tracing_subscriber::EnvFilter;

use rust_lgbm::structures::{Strategy, PriceState, Features, TheoMap, Theo, print_theos};
use rust_lgbm::structures::orders::OrderBook;
use rust_lgbm::utils::{print_all_prices, check_orderbook,print_pnl_stats};
use rust_lgbm::exchanges::binance::perp::spawn_binance_futures_ws;
use rust_lgbm::exchanges::binance::spot::spawn_binance_spot_ws;
use rust_lgbm::exchanges::bitvavo::client::{init_bitvavo_client, BV_WS_CLIENT};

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
    let state    = Arc::new(Mutex::new(HashMap::<String, PriceState>::new()));
    let strat    = Arc::new(Mutex::new(Strategy::new(UL.to_string())));
    let orders   = Arc::new(Mutex::new(OrderBook::default()));
    let features = Arc::new(Mutex::new(HashMap::<String, Features>::new()));
    let spans    = vec![3, 30, 300, 3000];
    let theo_map: TheoMap = Arc::new(DashMap::new());
    theo_map.insert(UL.to_string(), Arc::new(Theo::new()));

    // === 3️⃣ Connect to Bitvavo via SOCKS5 proxy ===
    println!("🚀 Connecting Bitvavo client...");
    init_bitvavo_client(strat.clone(), orders.clone()).await?;
    println!("✅ Bitvavo connected & authenticated");

    // === 4️⃣ Define symbols ===
    let perp_symbols = vec![UL.to_string()];
    let spot_symbols = vec!["EURUSDT".to_string()];

    // === 5️⃣ Launch Binance Spot WS ===
    println!("🚀 Starting Binance Spot WS...");
    spawn_binance_spot_ws(spot_symbols.clone(), state.clone());

    // === 6️⃣ Launch Binance Futures WS ===
    println!("🚀 Starting Binance Futures WS...");
    spawn_binance_futures_ws(
        perp_symbols,
        state.clone(),
        strat.clone(),
        features.clone(),
        spans.clone(),
        orders.clone(),
        theo_map.clone(),
    );


    // === 8️⃣ Periodic diagnostics ===
    {
        let strat_clone    = strat.clone();
        let state_clone    = state.clone();
        let orders_clone   = orders.clone();
        let features_clone = features.clone();
        let theo_map_clone = theo_map.clone();

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                print_all_prices(state_clone.clone()).await;
                check_orderbook(orders_clone.clone()).await;
                print_theos(&theo_map_clone);
                print_pnl_stats(strat_clone.clone(), theo_map_clone.clone(), UL).await;


                let map = features_clone.lock().await;
                Features::print_features(&map);
                drop(map); // unlock early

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
