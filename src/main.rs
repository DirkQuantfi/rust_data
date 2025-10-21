use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use std::fs;
use std::path::Path;

use aster_rust::structures::structures::{Strategy, PriceState};
use aster_rust::structures::Features;
use aster_rust::structures::orders::OrderBook;

use aster_rust::utils::{print_all_prices, print_strategy,check_orderbook};
use aster_rust::prediction::FeatureState;
use aster_rust::exchanges::binance::perp::spawn_binance_futures_ws;
use aster_rust::exchanges::asterdex::perp::ws::{spawn_aster_bookticker_ws};
use aster_rust::exchanges::asterdex::rest::AsterRest;
use aster_rust::exchanges::asterdex::ws::{start_aster_ws_listener};
use aster_rust::exchanges::binance::spot::spawn_binance_spot_ws;

use parking_lot::RwLock;
use onnxruntime::environment::Environment;
use dotenvy::dotenv;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    // 🧩 Load environment variables (API keys, etc.)
    dotenv().ok();

    tracing_subscriber::fmt()
    .with_env_filter(EnvFilter::from_default_env()) // e.g. RUST_LOG=info
    .with_target(false)
    .compact()
    .init();


    const UL: &str = "HYPE";

    // --- Shared runtime state ---
    let state = Arc::new(Mutex::new(HashMap::<String, PriceState>::new()));
    let strat = Arc::new(Mutex::new(Strategy::new(UL.to_string())));
    let orders = Arc::new(Mutex::new(OrderBook::default()));

    // --- Feature storage ---
    let features = Arc::new(Mutex::new(HashMap::<String, Features>::new()));
    let spans = vec![1,10, 100, 1000];

    // --- Load feature list for model ---

    // --- Build full path dynamically ---
    let file_path = format!("/home/dirk/aster_rust/models/lgbm_perp_{}USDT_TRADES_features.json", UL);
    let path = Path::new(&file_path);

    if !path.exists() {
        panic!("File not found: {}", file_path);
    }
    let feature_json = fs::read_to_string(file_path)?;
    let _feature_list: Vec<String> = serde_json::from_str(&feature_json)?;

    // --- Initialize Aster REST client ---
    let rest_client = Arc::new(AsterRest::new());

    // --- Set trading symbols ---
    let perp_symbols = vec![UL.to_string()];

    // --- Launch Aster DEX bookTicker WS ---
    println!("🚀 Starting Aster DEX bookTicker WS...");
    spawn_aster_bookticker_ws(perp_symbols.clone(), state.clone());

    println!("🚀 Starting Aster DEX WS listener...");
    tokio::spawn(start_aster_ws_listener(
        state.clone(),
        orders.clone(),
        strat.clone(),
        rest_client.clone(),
    ));

    // --- Launch Binance Futures WS (main inference + trading loop) ---
    println!("🚀 Starting Binance WS...");
    spawn_binance_futures_ws(perp_symbols, state.clone(),strat.clone(), features.clone(), spans.clone(), orders.clone());

    
    // --- Periodic status printing ---
    let state_clone = state.clone();
    let orders_clone = orders.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            print_all_prices(state_clone.clone()).await;
            check_orderbook(orders_clone.clone()).await;
        }
    });

    // --- Keep process alive forever ---
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}