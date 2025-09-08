use anyhow::Result;
use tokio::main;
use futures_util::StreamExt;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use serde_json::Value;
use chrono::{Utc, TimeZone};

#[tokio::main]
async fn main() -> Result<()> {
    // Connect to Binance WebSocket (ETHUSDT bookTicker stream)
    let binance_ws_url = "wss://fstream.binance.com/ws/ethusdt@bookTicker";
    let (ws_stream, _) = connect_async(binance_ws_url).await?;
    let (_write, mut read) = ws_stream.split();

    println!("✅ Connected to Binance WebSocket stream.");

    // Read messages in loop
    while let Some(msg) = read.next().await {
        let msg = msg?;

        if let WsMessage::Text(text) = msg {
            // Parse JSON
            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                // Extract "E" = event time in ms
                if let Some(event_time_ms) = json_msg["E"].as_i64() {
                    if let Some(event_time) = Utc.timestamp_millis_opt(event_time_ms).single() {
                        let now = Utc::now();
                        let latency_ms = (now - event_time).num_milliseconds();
                        println!("⏱️  Binance latency: {} ms", latency_ms);
                    } else {
                        println!("⚠️  Could not convert event time.");
                    }
                } else {
                    println!("⚠️  No 'E' (event time) field in message.");
                }
            } else {
                println!("⚠️  Failed to parse WebSocket message as JSON.");
            }
        }
    }

    Ok(())
}