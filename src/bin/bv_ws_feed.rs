use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use url::Url;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    println!("🌐 Connecting to Bitvavo WS...");
    let (mut ws_stream, _) = connect_async(url).await?;
    println!("✅ Connected to Bitvavo");

    // Subscribe to BTC-EUR ticker
    let subscribe_msg = json!({
        "action": "subscribe",
        "channels": [{
            "name": "ticker",
            "markets": ["BTC-EUR"]
        }]
    });

    ws_stream.send(Message::Text(subscribe_msg.to_string())).await?;
    println!("📡 Subscribed to BTC-EUR ticker");

    // Wait for subscription confirmation
    if let Some(msg) = ws_stream.next().await {
        if let Ok(Message::Text(txt)) = msg {
            println!("📥 [Bitvavo Reply] {}", txt);
        }
    }

    // Track best bid/ask
    let mut best_bid: Option<String> = None;
    let mut best_ask: Option<String> = None;

    println!("🔍 Listening for ticker updates...\n");

    while let Some(msg) = ws_stream.next().await {
        match msg {
            Ok(Message::Text(txt)) => {
                println!("📥 [RAW] {}", txt);

                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                    if val["event"] == "ticker" {
                        if let Some(bid) = val["bestBid"].as_str() {
                            best_bid = Some(bid.to_string());
                        }
                        if let Some(ask) = val["bestAsk"].as_str() {
                            best_ask = Some(ask.to_string());
                        }

                        let b = best_bid.as_deref().unwrap_or("-");
                        let a = best_ask.as_deref().unwrap_or("-");
                        println!("📊 BTC-EUR | bid {} / ask {}", b, a);
                    }
                }
            }
            Ok(Message::Ping(payload)) => {
                ws_stream.send(Message::Pong(payload)).await?;
            }
            Ok(Message::Close(reason)) => {
                eprintln!("⚠️ WS closed: {:?}", reason);
                break;
            }
            Err(e) => {
                eprintln!("❌ WS error: {}", e);
                break;
            }
            _ => {}
        }
    }

    println!("🔌 Connection ended");
    Ok(())
}
