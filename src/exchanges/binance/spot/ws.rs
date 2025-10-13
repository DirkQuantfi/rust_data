use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage, WebSocketStream, MaybeTlsStream};
use tokio::net::TcpStream;
use futures_util::StreamExt;
use chrono::{Utc, DateTime};
use serde::Deserialize;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;


use crate::structures::{Strategy, PriceState};

/// Spawn a Binance Spot WS task for a list of symbols
pub fn spawn_binance_spot_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) {
    for symbol in symbols.into_iter() {
        let state_clone = state.clone();
        let sym_copy = symbol.clone();

        tokio::spawn(async move {
            let url = format!("wss://stream.binance.com:9443/ws/{}@bookTicker", sym_copy.to_lowercase());
            if let Ok((ws_stream, _)) = connect_async(url).await {
                println!("✅ Connected Spot WS for {}", sym_copy);
                let (_write, mut read) = ws_stream.split();

                while let Some(msg) = read.next().await {
                    if let Ok(WsMessage::Text(text)) = msg {
                        // --- parse incoming spot message ---
                        if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_spot(&text) {
                            let mut map = state_clone.lock().await;
                            let entry = map.entry(format!("Spot-{}", sym)).or_default();
                            entry.push_book(bid_px, bid_sz, ask_px, ask_sz, ts);

                            // Optional: print
                            //println!("[Spot] {} bid={:.4}, ask={:.4}", sym, bid_px, ask_px);
                        }
                    }
                }
            }
        });
    }
}


pub fn parse_binance_spot(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let t: BinanceSpotBookTicker = serde_json::from_str(text).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_millis() as u64;
    Some((t.symbol, t.bid_px.parse().ok()?, t.bid_sz.parse().ok()?, t.ask_px.parse().ok()?, t.ask_sz.parse().ok()?, now))
}

#[derive(Debug, Deserialize)]
pub struct BinanceSpotBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
}
