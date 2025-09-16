use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage, WebSocketStream, MaybeTlsStream};
use tokio::net::TcpStream;
use futures_util::StreamExt;
use chrono::{Utc, DateTime};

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
                        if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = crate::structures::parse_binance_spot(&text) {
                            let mut map = state_clone.lock().await;
                            let entry = map.entry(format!("Spot-{}", sym)).or_default();
                            entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);

                            // Optional: print
                            //println!("[Spot] {} bid={:.4}, ask={:.4}", sym, bid_px, ask_px);
                        }
                    }
                }
            }
        });
    }
}
