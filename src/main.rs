use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use std::fs;

use aster_rust::structures::structures::{Strategy, PriceState};
use aster_rust::structures::Features;
use aster_rust::structures::orders::OrderBook;

use aster_rust::utils::{print_all_prices, print_strategy};
use aster_rust::prediction::FeatureState;
use aster_rust::exchanges::binance::perp::spawn_binance_futures_ws;
use aster_rust::exchanges::asterdex::perp::ws::{spawn_aster_bookticker_ws};
use aster_rust::exchanges::binance::spot::spawn_binance_spot_ws;

use parking_lot::RwLock;
use onnxruntime::environment::Environment;
use dotenvy::dotenv;

#[tokio::main]
async fn main() -> Result<()> {
    // 🧩 Load environment variables (API keys, etc.)
    dotenv().ok();

    const UL: &str = "ETH";

    // --- Shared runtime state ---
    let state = Arc::new(Mutex::new(HashMap::<String, PriceState>::new()));
    let strat = Arc::new(Mutex::new(Strategy::new(UL.to_string())));
    let orders = Arc::new(Mutex::new(OrderBook::default()));

    // --- Feature storage ---
    let features = Arc::new(Mutex::new(HashMap::<String, Features>::new()));
    let spans = vec![10, 100, 1000, 10_000];

    // --- Load feature list for model ---
    let feature_json = fs::read_to_string("models/lgbm_perp_ETH_TRADES_features.json")?;
    let _feature_list: Vec<String> = serde_json::from_str(&feature_json)?;

    // --- Set trading symbols ---
    let perp_symbols = vec![UL.to_string()];

    // --- Launch Aster DEX bookTicker WS ---
    println!("🚀 Starting Aster DEX bookTicker WS...");
    spawn_aster_bookticker_ws(perp_symbols.clone(), state.clone());

    // --- Launch Binance Futures WS (main inference + trading loop) ---
    println!("🚀 Starting Binance WS...");
    spawn_binance_futures_ws(
        perp_symbols,
        state.clone(),
        strat.clone(),
        features.clone(),
        spans.clone(),
        orders.clone(),
    );

    // --- Optional: Binance Spot data feed ---
    // spawn_binance_spot_ws(...)

    // --- Periodic status printing ---
    let state_clone = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            print_all_prices(state_clone.clone()).await;
        }
    });

    // --- Keep process alive forever ---
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}
