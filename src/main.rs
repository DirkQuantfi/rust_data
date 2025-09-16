use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use std::{collections::HashMap, sync::Arc, time::{SystemTime, Instant, UNIX_EPOCH}};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use chrono::{DateTime, Utc};

use bv_rust::structures::{Strategy, PriceState, parse_binance_fut, parse_binance_spot, parse_bitvavo,};


use bv_rust::theo::{update_orders_to_theo,update_theo};
use bv_rust::utils::{print_all_prices, print_strategy};
use bv_rust::structures::OrderStatus;

use bv_rust::exchanges::bitvavo::ws::{ bv_connect_authenticated_ws, spawn_writer_channel_with_feed,spawn_bitvavo_market_ws,};
use bv_rust::exchanges::bitvavo::rest::update_start_position;
use bv_rust::exchanges::binance::perp::{spawn_binance_futures_ws};
use bv_rust::exchanges::binance::spot::{spawn_binance_spot_ws};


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

    // --- Binance Futures WS ---
    let fut_symbols = vec![format!("{}USDT", UL)];
    spawn_binance_futures_ws(fut_symbols, state.clone(), strat.clone(), ws_writer_bv.clone());

    // --- 4️⃣ Periodic printing ---
    let state_clone_for_loop = state.clone();
    let strat_clone_for_loop = strat.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            print_all_prices(state_clone_for_loop.clone()).await;
            print_strategy(strat_clone_for_loop.clone()).await;
        }
    });

    // Keep main alive
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}
