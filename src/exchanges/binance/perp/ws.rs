use std::{
    collections::HashMap,
    fs,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::Value;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMessage};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use ort::{tensor::Shape, session::Session, value::Tensor};
use chrono::Utc;
use dashmap::DashMap;
use lazy_static::lazy_static;
use crate::strategy::update_orders;
use futures_util::TryStreamExt;
use tokio::sync::watch;
use core_affinity;
use std::thread;
use core_affinity::CoreId; 
use tokio::time::Duration;
use tokio::time::timeout;

use crate::structures::{AtomicPriceState, AtomicFeatures, Strategy, OrderBook, AtomicTheo};


// ----------------------------------------------
//  GLOBAL STATE
// ----------------------------------------------

static TRADE_COUNT: AtomicU64 = AtomicU64::new(0);
/// Global per-symbol pending trade counter
lazy_static::lazy_static! {
    pub static ref TRADE_PENDING: dashmap::DashMap<String, AtomicU64> = dashmap::DashMap::new();
}

/// Spawn a BookTicker WS task on a dedicated pinned core with latency logging
pub fn spawn_bookticker_with_drain(
    symbol: String,
    perp_state: Arc<AtomicPriceState>,
    core: CoreId,
) {
    std::thread::spawn(move || {
        // Pin this thread to the specified core
        core_affinity::set_for_current(core);

        // Single-threaded Tokio runtime
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let sym_upper = symbol.to_uppercase();
            let stream_url = format!(
                "wss://fstream.binance.com/ws/{}usdt@bookTicker",
                sym_upper.to_lowercase()
            );

            println!("🌐 Connecting to Binance BookTicker WS for {} → {}", sym_upper, stream_url);

            match connect_async(&stream_url).await {
                Ok((ws_stream, _)) => {
                    println!("✅ Pinned BookTicker WS connected for {} → {}", sym_upper, stream_url);
                    let (_write, mut read) = ws_stream.split();

                    loop {
                        let mut latest: Option<String> = None;
                        let mut drained_count = 0usize;

                        // Drain all pending messages quickly
                        loop {
                            let msg = tokio::time::timeout(
                                std::time::Duration::from_nanos(1000),
                                read.next()
                            )
                            .await;

                            match msg {
                                Ok(Some(Ok(WsMessage::Text(txt)))) => {
                                    latest = Some(txt);
                                    drained_count += 1;
                                }
                                Ok(Some(Ok(_))) => { /* ignore non-text */ }
                                Ok(Some(Err(e))) => {
                                    eprintln!("❌ [{}] WS read error: {:?}", sym_upper, e);
                                }
                                Ok(None) => break, // stream closed
                                Err(_) => break,   // timeout reached
                            }
                        }

                        if let Some(txt) = latest {
                            if drained_count > 1 {
                                //println!("⚡ [{}] drained {} queued messages", sym_upper, drained_count - 1);
                            }

                            // Parse exchange timestamp from JSON
                            if let Ok(json) = serde_json::from_str::<Value>(&txt) {
                                if let Some(ts) = json.get("T").and_then(|v| v.as_i64()) {
                                    let now_micros = SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap()
                                        .as_micros() as i64;
                                    let diff = now_micros - ts*1000; //ts is in ms
                                    //println!("⏱️ [{}] latency: {} µs | msg: {}", sym_upper, diff, txt);
                                } else {
                                    println!("📘 [{}] latest BookTicker msg: {}", sym_upper, txt);
                                }
                            } else {
                                println!("📘 [{}] latest BookTicker msg (invalid JSON): {}", sym_upper, txt);
                            }

                            // Call atomic handler
                            handle_bookticker_msg_atomic(&txt, perp_state.clone()).await;
                        }

                        tokio::task::yield_now().await; // allow other tasks to run
                    }
                }
                Err(e) => eprintln!("❌ BookTicker WS connection error for {}: {:?}", sym_upper, e),
            }
        });
    });
}



// ----------------------------------------------
//  BOOKTICKER HANDLER
// ----------------------------------------------

/// Handle Binance Futures bookTicker messages using atomic price state
/// Handle Binance Futures bookTicker messages using atomic price state
pub async fn handle_bookticker_msg_atomic(
    text: &str,
    perp_state: Arc<AtomicPriceState>,
) {
    // Parse the incoming message
    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_fut(text) {
        // Atomic update
        perp_state.update(bid_px, bid_sz, ask_px, ask_sz, ts);
    }
}




// ----------------------------------------------
//  MESSAGE PARSERS
// ----------------------------------------------

#[derive(Debug, Deserialize)]
pub struct BinanceFutBookTicker {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "b")]
    pub bid_px: String,
    #[serde(rename = "B")]
    pub bid_sz: String,
    #[serde(rename = "a")]
    pub ask_px: String,
    #[serde(rename = "A")]
    pub ask_sz: String,
    #[serde(rename = "E")]
    pub event_time: u64,
}



pub fn parse_binance_fut(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let t: BinanceFutBookTicker = serde_json::from_str(text).ok()?;
    Some((
        t.symbol,
        t.bid_px.parse().ok()?,
        t.bid_sz.parse().ok()?,
        t.ask_px.parse().ok()?,
        t.ask_sz.parse().ok()?,
        t.event_time,
    ))
}

// ----------------------------------------------
//  UTILS
// ----------------------------------------------

pub async fn calculate_open_orders_amount(orders: Arc<Mutex<OrderBook>>) -> (f64, f64) {
    let orders = orders.lock().await;
    let mut buy_total = 0.0;
    let mut sell_total = 0.0;

    for (_id, order) in orders.orders.iter() {
        let size = order.qty;
        match order.side.to_uppercase().as_str() {
            "BUY" => buy_total += size,
            "SELL" => sell_total += size,
            _ => (),
        }
    }

    (buy_total, sell_total)
}



