use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{mpsc, Mutex};
use tokio::sync::mpsc::UnboundedSender;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use crate::structures::PriceState;

/// 🧠 Spawn Aster DEX WS bookTicker listeners → update shared PriceState
pub fn spawn_aster_bookticker_ws(symbols: Vec<String>, state: Arc<Mutex<HashMap<String, PriceState>>>) {
    for symbol in symbols {
        let state_clone = state.clone();
        let sym_copy = symbol.clone();

        tokio::spawn(async move {
            let ws_url = format!(
                "wss://fstream.asterdex.com/stream?streams={}usdt@bookTicker",
                sym_copy.to_lowercase()
            );
            println!("🔌 Connecting to Aster DEX public WS → {}", ws_url);

            match connect_async(&ws_url).await {
                Ok((mut ws_stream, _)) => {
                    println!("✅ Connected Aster DEX bookTicker for {}", sym_copy);
                    while let Some(msg) = ws_stream.next().await {
                        if let Ok(WsMessage::Text(text)) = msg {
                            //println!("📩 RAW Aster bookTicker: {}", text);
                            handle_aster_bookticker_msg(&text, &sym_copy, state_clone.clone()).await;
                        }
                    }
                }
                Err(e) => eprintln!("❌ Failed to connect Aster WS for {}: {:?}", sym_copy, e),
            }
        });
    }
}

/// 📊 Handle Aster bookTicker messages → update PriceState
async fn handle_aster_bookticker_msg(text: &str, _sym: &str, state: Arc<Mutex<HashMap<String, PriceState>>>) {
    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_aster_bookticker(text) {
        let mut map = state.lock().await;
        let entry = map.entry(format!("Aster-{}", sym)).or_default();
        entry.push_book(bid_px, bid_sz, ask_px, ask_sz, ts);
    }
}

pub fn parse_aster_bookticker(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    let data = v.get("data")?;

    Some((
        data.get("s")?.as_str()?.to_string(),        // symbol
        data.get("b")?.as_str()?.parse().ok()?,      // bid price
        data.get("B")?.as_str()?.parse().ok()?,      // bid qty
        data.get("a")?.as_str()?.parse().ok()?,      // ask price
        data.get("A")?.as_str()?.parse().ok()?,      // ask qty
        data.get("E")?.as_u64()?,                    // event time
    ))
}

/// Structure of Aster's bookTicker update
#[derive(Debug, Deserialize)]
pub struct AsterBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
    #[serde(rename = "E")] pub event_time: u64,
}

/// 🔐 Connect to authenticated Aster DEX WebSocket (for user/orders)
/// Automatically fetches a listenKey via REST and opens a WS on it.
pub async fn asterdex_connect_authenticated_ws(api_key: &str, _api_secret: &str) -> Result<UnboundedSender<WsMessage>> {
    println!("🔐 Requesting Aster DEX listenKey...");
    let client = Client::new();
    let res = client
        .post("https://fapi.asterdex.com/fapi/v1/listenKey")
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?;

    let body = res.text().await?;
    let listen_key: String = serde_json::from_str::<serde_json::Value>(&body)?["listenKey"]
        .as_str()
        .unwrap_or_default()
        .to_string();

    if listen_key.is_empty() {
        anyhow::bail!("❌ Failed to obtain listenKey: {}", body);
    }

    // ✅ Use Binance-style authenticated WebSocket
    let ws_url = format!("wss://fstream.asterdex.com/stream?listenKey={}", listen_key);
    println!("🔐 Connecting to authenticated Aster DEX WS → {}", ws_url);

    let (ws_stream, _) = connect_async(&ws_url).await?;
    let (mut write, mut read) = ws_stream.split();

    // 📥 Reader loop
    tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                Ok(WsMessage::Text(text)) => println!("📩 Aster DEX (auth): {}", text),
                Ok(WsMessage::Ping(_)) => println!("🏓 Ping from Aster DEX"),
                Ok(WsMessage::Close(frame)) => {
                    println!("⚠️ Aster DEX WS closed: {:?}", frame);
                    break;
                }
                Err(e) => {
                    eprintln!("❌ Aster DEX WS error: {:?}", e);
                    break;
                }
                _ => {}
            }
        }
        println!("⚠️ Aster DEX WS read loop ended");
    });

    // 📤 Writer channel for outbound WS messages
    let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Err(e) = write.send(msg).await {
                eprintln!("❌ Failed to send WS message: {:?}", e);
            }
        }
    });

    println!("✅ Aster DEX authenticated WS ready!");
    Ok(tx)
}
