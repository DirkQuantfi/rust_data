use std::sync::Arc;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use futures_util::StreamExt;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::Deserialize;

use crate::structures::atomic_price::AtomicPriceState;

/// Spawn a Binance Spot WS task for a single symbol using AtomicPriceState
pub fn spawn_binance_spot_ws_atomic(
    symbol: String,
    state: Arc<AtomicPriceState>,
) {
    tokio::spawn(async move {
        let url = format!("wss://stream.binance.com:9443/ws/{}@bookTicker", symbol.to_lowercase());
        if let Ok((ws_stream, _)) = connect_async(url).await {
            println!("✅ Connected Spot WS for {}", symbol);
            let (_write, mut read) = ws_stream.split();

            while let Some(msg) = read.next().await {
                if let Ok(WsMessage::Text(text)) = msg {
                    // --- parse incoming spot message ---
                    if let Some((bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_spot_atomic(&text) {
                        state.update(bid_px, bid_sz, ask_px, ask_sz, ts);

                        // Optional: print snapshot
                        let (b, bs, a, asz, ts) = state.snapshot();
                        // println!("[Spot] {} bid {:.4} ({:.4}) / ask {:.4} ({:.4}) ts {}", symbol, b, bs, a, asz, ts);
                    }
                }
            }
        }
    });
}

/// Parse incoming Binance Spot book ticker JSON into AtomicPriceState fields
pub fn parse_binance_spot_atomic(text: &str) -> Option<(f64, f64, f64, f64, u64)> {
    let t: BinanceSpotBookTicker = serde_json::from_str(text).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_millis() as u64;
    Some((
        t.bid_px.parse().ok()?,
        t.bid_sz.parse().ok()?,
        t.ask_px.parse().ok()?,
        t.ask_sz.parse().ok()?,
        now,
    ))
}

#[derive(Debug, Deserialize)]
pub struct BinanceSpotBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
}
