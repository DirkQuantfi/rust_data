use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;

#[tokio::main]
async fn main() {
    // Try the possible "command" endpoints.
    let urls = [
        "wss://fapi.asterdex.com/ws",
        "wss://fstream.asterdex.com/ws",
        "wss://fapi.asterdex.com/stream",
    ];

    for url in urls {
        println!("🔌 Testing Aster DEX WS endpoint: {}", url);

        match connect_async(url).await {
            Ok((mut ws_stream, _)) => {
                println!("✅ Connected to {}", url);

                // Build a simple ping command
                let ping = json!({ "method": "order.ping" });
                let payload = serde_json::to_string(&ping).unwrap();
                ws_stream.send(Message::Text(payload)).await.unwrap();

                // Listen for one message back
                if let Some(msg) = ws_stream.next().await {
                    println!("📩 Response from {} → {:?}", url, msg);
                } else {
                    println!("⚠️ No response from {}", url);
                }

                // Cleanly close connection
                ws_stream.close(None).await.unwrap();
            }
            Err(e) => {
                eprintln!("❌ Failed to connect to {}: {:?}", url, e);
            }
        }

        println!("─────────────────────────────");
    }
}
