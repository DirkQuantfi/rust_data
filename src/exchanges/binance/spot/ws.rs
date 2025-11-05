use std::{
    sync::Arc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use serde::Deserialize;
use tungstenite::{connect, Message};
use url::Url;

use crate::structures::atomic_price::AtomicPriceState;

/// Spawns a **blocking** Binance Spot WebSocket feed for one symbol.
/// Runs in its own thread and updates `AtomicPriceState` atomically.
pub fn spawn_binance_spot_sync(symbol: String, state: Arc<AtomicPriceState>) {
    thread::spawn(move || {
        loop {
            let url = format!(
                "wss://stream.binance.com:9443/ws/{}@bookTicker",
                symbol.to_lowercase()
            );
            println!("🌐 Connecting to Binance Spot WS for {}...", symbol);

            match connect(Url::parse(&url).unwrap()) {
                Ok((mut socket, _response)) => {
                    println!("✅ Connected to Binance Spot WS for {}", symbol);

                    loop {
                        match socket.read_message() {
                            Ok(Message::Text(text)) => {
                                // Optional: print raw message for debugging
                                // println!("🧾 [Binance RAW] {}", text);

                                if let Some((bid_px, bid_sz, ask_px, ask_sz, ts)) =
                                    parse_binance_spot_atomic(&text)
                                {
                                    state.update(bid_px, bid_sz, ask_px, ask_sz, ts);

                                    // Optional snapshot print
                                    // let (b, bs, a, asz, ts) = state.snapshot();
                                    // println!(
                                    //     "[Spot] {} bid {:.4} ({:.4}) / ask {:.4} ({:.4}) ts {}",
                                    //     symbol, b, bs, a, asz, ts
                                    // );
                                }
                            }

                            Ok(Message::Ping(payload)) => {
                                let _ = socket.write_message(Message::Pong(payload));
                            }

                            Ok(Message::Close(reason)) => {
                                eprintln!("⚠️ Binance Spot WS closed for {}: {:?}", symbol, reason);
                                break;
                            }

                            Err(e) => {
                                eprintln!("❌ Binance Spot WS error for {}: {}", symbol, e);
                                break;
                            }

                            _ => {}
                        }
                    }
                }

                Err(e) => {
                    eprintln!("❌ Binance Spot connection error for {}: {}", symbol, e);
                }
            }

            eprintln!("🔄 Reconnecting Binance Spot WS for {} in 3s...", symbol);
            thread::sleep(Duration::from_secs(3));
        }
    });
}

/// Parse incoming Binance Spot book ticker JSON into AtomicPriceState fields.
pub fn parse_binance_spot_atomic(text: &str) -> Option<(f64, f64, f64, f64, u64)> {
    let t: BinanceSpotBookTicker = serde_json::from_str(text).ok()?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;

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
