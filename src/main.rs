use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use std::{collections::HashMap, sync::Arc, time::{SystemTime, Instant, UNIX_EPOCH}};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use chrono::{DateTime, Utc};
use std::fs;
use bv_rust::structures::{Strategy,PriceState, parse_binance_fut, parse_binance_spot, parse_bitvavo,};


use bv_rust::theo::{update_orders_to_theo,update_theo};
use bv_rust::utils::{print_all_prices, print_strategy};
use bv_rust::structures::OrderStatus;

use bv_rust::exchanges::bitvavo::ws::{ bv_connect_authenticated_ws, spawn_writer_channel_with_feed,spawn_bitvavo_market_ws,};
use bv_rust::exchanges::bitvavo::rest::update_start_position;
use bv_rust::exchanges::binance::perp::{spawn_binance_futures_ws};
use bv_rust::exchanges::binance::spot::{spawn_binance_spot_ws};


use onnxruntime::environment::Environment;
use bv_rust::prediction::{extract_uls_from_features, spawn_binance_futures_ws_inference, FeatureState, };

use parking_lot::RwLock;



use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;
use futures_util::stream::SplitSink;

#[tokio::main]
async fn main() -> Result<()> {
    
    const UL: &str = "SOL";

    // Shared state
    let state = Arc::new(Mutex::new(HashMap::<String, PriceState>::new()));
    let strat = Arc::new(Mutex::new(Strategy::new(format!("{}", UL))));

    // Bitvavo symbols
    let bv_symbols = vec![format!("{}-EUR", UL)];

    // Call the function to fetch balance and update start_position
    update_start_position(strat.clone(), UL).await?;

    // --- Connect Bitvavo WS ---
    let (bv_write, bv_read) = bv_connect_authenticated_ws(&bv_symbols).await?;
    let ws_writer_bv = spawn_writer_channel_with_feed(bv_write, bv_read, bv_symbols.clone(), strat.clone());

    // --- Bitvavo market feed (book) ---
    let bv_symbols_market = vec![format!("{}-EUR", UL)];
    spawn_bitvavo_market_ws(bv_symbols_market, state.clone());

    // --- Binance Spot WS ---
    let spot_symbols = vec![format!("{}USDT", UL), "EURUSDT".to_string()];
    spawn_binance_spot_ws(spot_symbols, state.clone());


    use std::sync::mpsc::channel;

    
    // Load feature list
    let feature_json = fs::read_to_string("models/lgbm_perp_SOL_features.json")?;
    let feature_list: Vec<String> = serde_json::from_str(&feature_json)?;

    // Determine ULs dynamically
    let uls = extract_uls_from_features(&feature_list);
    println!("Monitoring ULs: {:?}", uls);

    let price_states = Arc::new(RwLock::new(HashMap::<String, PriceState>::new()));
    let features = Arc::new(RwLock::new(FeatureState::default()));
    let ema_windows = vec![3, 30, 300];

    // Load ONNX model
    let env = Environment::builder().with_name("bv_rust").build()?;
    let mut session = env
        .new_session_builder()?
        .with_model_from_file("models/lgbm_perp_SOL.onnx")?;

    // Initialize price states
    {
        let mut ps_map = price_states.write();
        for ul in &uls {
            ps_map.insert(ul.clone(), PriceState::default());
        }
    }

    let ema_windows = vec![3, 30, 300];
    // Spawn inference loop
    spawn_binance_futures_ws_inference(
        uls,
        feature_list,
        price_states,
        features,
        ema_windows,
        session,
    )
    .await?;


    // --- Periodic printing ---
    let state_clone_for_loop = state.clone();
    let strat_clone_for_loop = strat.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            //print_all_prices(state_clone_for_loop.clone()).await;
            print_strategy(strat_clone_for_loop.clone()).await;
        }
    });

    // Keep main alive
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}
