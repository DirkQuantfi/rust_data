use anyhow::Result;
use serde_json::{json, Value};
use std::{
    sync::Arc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tungstenite::{connect, Message};
use tungstenite::http::Request;

use crate::structures::atomic_price::AtomicPriceState;

/// Launches a Bitvavo WebSocket feed for one market.
/// The feed runs in its own blocking thread and updates `AtomicPriceState`.
pub fn spawn_bitvavo_feed_atomic(market: String, state: Arc<AtomicPriceState>) -> Result<()> {
    thread::spawn(move || loop {
        match run_bitvavo_feed(&market, &state) {
            Ok(_) => {
                eprintln!("✅ Bitvavo feed exited cleanly for {}", market);
                break;
            }
            Err(e) => {
                eprintln!("❌ Bitvavo feed error for {}: {}", market, e);
                eprintln!("⏳ Reconnecting in 3 seconds...");
                thread::sleep(Duration::from_secs(3));
            }
        }
    });

    Ok(())
}

/// One complete WebSocket session.
/// Errors return → caller handles reconnect.
fn run_bitvavo_feed(market: &str, state: &Arc<AtomicPriceState>) -> Result<()> {
    println!("🌐 Connecting to Bitvavo public WS...");

    // -------------------------------
    // CORRECT tungstenite 0.23 handshake
    // -------------------------------
    let request = Request::builder()
        .method("GET")
        .uri("wss://ws.bitvavo.com/v2/")
        .header("Host", "ws.bitvavo.com")
        .body(())
        .unwrap();

    let (mut socket, _response) = connect(request)?;

    println!("✅ Connected to Bitvavo feed");

    // -------------------------------------
    // SUBSCRIBE
    // -------------------------------------
    let subscribe_msg = json!({
        "action": "subscribe",
        "channels": [{
            "name": "ticker",
            "markets": [market]
        }]
    });

    socket.write_message(Message::Text(subscribe_msg.to_string()))?;
    println!("📡 Subscribed to Bitvavo ticker feed for {}", market);

    // Expected confirmation (optional)
    if let Ok(msg) = socket.read_message() {
        if let Message::Text(txt) = msg {
            println!("📥 [Bitvavo Reply] {}", txt);
        }
    }

    println!("🔍 Bitvavo ticker feed running for {}", market);

    // -------------------------------------
    // MAIN LOOP
    // -------------------------------------
    loop {
        match socket.read_message() {
            Ok(Message::Text(txt)) => {
                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                    if val["event"] == "ticker" {
                        if val["market"].as_str() != Some(market) {
                            continue;
                        }

                        let ts = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;

                        // BID
                        if let (Some(px), Some(sz)) = (
                            val["bestBid"].as_str().and_then(|s| s.parse::<f64>().ok()),
                            val["bestBidSize"].as_str().and_then(|s| s.parse::<f64>().ok()),
                        ) {
                            state.update_bid(px, sz, ts);
                        }

                        // ASK
                        if let (Some(px), Some(sz)) = (
                            val["bestAsk"].as_str().and_then(|s| s.parse::<f64>().ok()),
                            val["bestAskSize"].as_str().and_then(|s| s.parse::<f64>().ok()),
                        ) {
                            state.update_ask(px, sz, ts);
                        }
                    }
                }
            }

            Ok(Message::Ping(p)) => {
                let _ = socket.write_message(Message::Pong(p));
            }

            Ok(Message::Close(reason)) => {
                eprintln!("⚠️ Bitvavo WS closed: {:?}", reason);
                break;
            }

            Err(e) => {
                eprintln!("❌ Bitvavo WS error: {}", e);
                break;
            }

            _ => {}
        }
    }

    eprintln!("🛑 Bitvavo feed stopped for {}", market);
    Ok(())
}
