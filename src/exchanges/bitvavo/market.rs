use anyhow::Result;
use serde_json::{json, Value};
use std::{
    sync::Arc,
    thread,
    time::{SystemTime, UNIX_EPOCH, Duration},
};
use tungstenite::{connect, Message};
use url::Url;

use crate::structures::atomic_price::AtomicPriceState;

/// Launches a Bitvavo WebSocket feed for one market.
/// The feed runs in its own blocking thread and updates `AtomicPriceState` lock-free.
pub fn spawn_bitvavo_feed_atomic(market: String, state: Arc<AtomicPriceState>) -> Result<()> {
    // Spawn the blocking WebSocket in its own OS thread
    thread::spawn(move || {
        loop {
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
        }
    });

    Ok(())
}

fn run_bitvavo_feed(market: &str, state: &Arc<AtomicPriceState>) -> Result<()> {
    use std::time::{SystemTime, UNIX_EPOCH};
    use tungstenite::{connect, Message};
    use serde_json::Value;
    use url::Url;

    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    println!("🌐 Connecting to Bitvavo public WS...");
    let (mut socket, _response) = connect(url)?;
    println!("✅ Connected to Bitvavo feed");

    // Subscribe to ticker updates
    let subscribe_msg = json!({
        "action": "subscribe",
        "channels": [{
            "name": "ticker",
            "markets": [market]
        }]
    });
    socket.write_message(Message::Text(subscribe_msg.to_string()))?;
    println!("📡 Subscribed to Bitvavo ticker feed for {}", market);

    // Wait for subscription confirmation
    if let Ok(msg) = socket.read_message() {
        if let Message::Text(txt) = msg {
            println!("📥 [Bitvavo Reply] {}", txt);
        }
    }

    println!("🔍 Bitvavo ticker feed running for {}", market);

    loop {
        match socket.read_message() {
            Ok(Message::Text(txt)) => {
                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                    if val["event"] == "ticker" {
                        if let Some(market_name) = val["market"].as_str() {
                            if market_name != market {
                                continue;
                            }

                            let ts = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_millis() as u64;

                            // update bid side if present
                            if let (Some(bid_px), Some(bid_sz)) = (
                                val["bestBid"].as_str().and_then(|s| s.parse::<f64>().ok()),
                                val["bestBidSize"].as_str().and_then(|s| s.parse::<f64>().ok()),
                            ) {
                                state.update_bid(bid_px, bid_sz, ts);
                            }

                            // update ask side if present
                            if let (Some(ask_px), Some(ask_sz)) = (
                                val["bestAsk"].as_str().and_then(|s| s.parse::<f64>().ok()),
                                val["bestAskSize"].as_str().and_then(|s| s.parse::<f64>().ok()),
                            ) {
                                state.update_ask(ask_px, ask_sz, ts);
                            }

                            // get current snapshot for print
                            //let (b, bs, a, asz, _) = state.snapshot();
                            //if b > 0.0 && a > 0.0 {
                            //    let mid = 0.5 * (a + b);
                            //    let spread_bps = (a - b) / mid * 10_000.0;
                                //println!(
                                //    "📊 {} | bid {:.2} ({:.4}) / ask {:.2} ({:.4}) | mid {:.2} | spread {:.2} bps",
                                //    market, b, bs, a, asz, mid, spread_bps
                                //);
                            //}
                        }
                    }
                }
            }

            Ok(Message::Ping(payload)) => {
                let _ = socket.write_message(Message::Pong(payload));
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
