use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use url::Url;

use crate::structures::atomic_price::AtomicPriceState;

/// Spawns a Bitvavo public WebSocket feed for **one market**
/// and updates the shared `AtomicPriceState` lock-free.
pub async fn spawn_bitvavo_feed_atomic(
    market: String,
    state: Arc<AtomicPriceState>,
) -> Result<()> {
    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    println!("🌐 Connecting to Bitvavo public WS...");
    let (mut ws_stream, _) = connect_async(url).await?;
    println!("✅ Connected to Bitvavo feed");

    // Subscribe to ticker channel for the single market
    let subscribe_msg = json!({
        "action": "subscribe",
        "channels": [{
            "name": "ticker",
            "markets": [market.clone()]
        }]
    });

    ws_stream.send(Message::Text(subscribe_msg.to_string())).await?;
    println!("📡 Subscribed to Bitvavo ticker feed for {}", market);

    // Wait for subscription confirmation
    if let Some(msg) = ws_stream.next().await {
        if let Ok(Message::Text(txt)) = msg {
            println!("📥 [Bitvavo Reply] {}", txt);
        }
    }

    // Spawn background WS handler
    tokio::spawn(async move {
        println!("🔍 Bitvavo ticker feed running for {}", market);

        while let Some(msg) = ws_stream.next().await {
            match msg {
                Ok(Message::Text(txt)) => {
                    if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                        if val["event"] == "ticker" {
                            if let Some(market_name) = val["market"].as_str() {
                                // Ignore other markets
                                if market_name != market {
                                    continue;
                                }

                                let bid_px = val["bestBid"]
                                    .as_str()
                                    .and_then(|s| s.parse::<f64>().ok());
                                let ask_px = val["bestAsk"]
                                    .as_str()
                                    .and_then(|s| s.parse::<f64>().ok());
                                let bid_sz = val["bestBidSize"]
                                    .as_str()
                                    .and_then(|s| s.parse::<f64>().ok());
                                let ask_sz = val["bestAskSize"]
                                    .as_str()
                                    .and_then(|s| s.parse::<f64>().ok());

                                if let (Some(bid_px), Some(ask_px), Some(bid_sz), Some(ask_sz)) =
                                    (bid_px, ask_px, bid_sz, ask_sz)
                                {
                                    let ts = SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_millis() as u64;

                                    // ✅ Atomic update, lock-free
                                    state.update(bid_px, bid_sz, ask_px, ask_sz, ts);

                                    //println!(
                                    //    "📊 {} | bid {:.2} ({:.4}) / ask {:.2} ({:.4})",
                                    //    market, bid_px, bid_sz, ask_px, ask_sz
                                    //);
                                }
                            }
                        }
                    }
                }

                Ok(Message::Ping(payload)) => {
                    let _ = ws_stream.send(Message::Pong(payload)).await;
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

        eprintln!("🛑 Bitvavo feed stopped for {}. Consider restarting it.", market);
    });

    Ok(())
}
