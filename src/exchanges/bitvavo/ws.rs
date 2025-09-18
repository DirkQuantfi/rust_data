use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

use futures_util::{StreamExt, SinkExt};
use futures_util::stream::{SplitSink, SplitStream};

use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream, MaybeTlsStream};
use tokio_tungstenite::{tungstenite::Message as WsMessage};

use tokio::net::TcpStream;
use url::Url;
use chrono::Utc;
use serde::Serialize;
use serde_json::Value;

use hmac::{Hmac, Mac};
use sha2::Sha256;


use crate::exchanges::bitvavo::types::AuthMessage;
use crate::structures::{Strategy, OrderStatus};
use std::collections::HashMap;
use anyhow::Result;


use crate::structures::PriceState;
use crate::structures::parse_bitvavo;

/// Type alias for the WebSocket stream
pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Type alias for HMAC-SHA256
type HmacSha256 = Hmac<Sha256>;

#[derive(Serialize)]
struct Channel<'a> {
    name: &'a str,
    markets: Vec<&'a str>,
}

#[derive(Serialize)]
struct SubscribeMessage<'a> {
    action: &'a str,
    channels: Vec<Channel<'a>>,
}
type BvWsSplit = (
    SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
);

pub async fn bv_connect_authenticated_ws(
    symbols: &[String],
) -> anyhow::Result<BvWsSplit> {
    let api_key = std::env::var("BITVAVO_KEY")?;
    let api_secret = std::env::var("BITVAVO_SECRET")?;

    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    // --- Authenticate ---
    let timestamp = Utc::now().timestamp_millis();
    let signature = create_signature_hex(timestamp, "GET", "/v2/websocket", &api_secret);
    let auth_msg = AuthMessage {
        action: "authenticate",
        key: &api_key,
        signature: &signature,
        timestamp,
        window: Some(10_000),
    };
    let auth_json = serde_json::to_string(&auth_msg)?;
    write.send(Message::Text(auth_json.clone())).await?;
    println!("➡️ Sent auth message: {}", auth_json);

    // Wait for auth response
    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Text(txt)) => {
                println!("📥 Auth response: {}", txt);
                if let Ok(value) = serde_json::from_str::<Value>(&txt) {
                    if value.get("event") == Some(&Value::String("authenticate".into())) {
                        if value.get("authenticated") == Some(&Value::Bool(true)) {
                            println!("✅ Authenticated successfully");
                            break;
                        } else {
                            anyhow::bail!("❌ Authentication failed: {}", txt);
                        }
                    }
                }
            }
            Ok(_) => continue,
            Err(e) => anyhow::bail!("❌ Auth WS error: {:?}", e),
        }
    }

    // --- Subscribe to account feed ---
    let markets: Vec<&str> = symbols.iter().map(|s| s.as_str()).collect();
    let sub_msg = SubscribeMessage {
        action: "subscribe",
        channels: vec![Channel {
            name: "account",
            markets,
        }],
    };
    let sub_json = serde_json::to_string(&sub_msg)?;
    write.send(Message::Text(sub_json.clone())).await?;
    println!("➡️ Sent subscribe message: {}", sub_json);

    Ok((write, read))
}



// Spawn Bitvavo writer channel with supervised reader and Auto-reconnect on SendError, WS closure, or read error.
pub fn spawn_writer_channel_with_feed(
    mut write_sink: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    mut read_stream: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    symbols: Vec<String>,
    strat: Arc<Mutex<Strategy>>,
) -> Arc<Mutex<UnboundedSender<Message>>> {
    let (tx, mut rx) = unbounded_channel::<Message>();
    let tx_arc = Arc::new(Mutex::new(tx));
    let tx_clone_outer = tx_arc.clone();
    let strat_clone_outer = strat.clone();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    if let Err(e) = write_sink.send(msg).await {
                        eprintln!("[Bitvavo WS] Send error: {:?}. Reconnecting...", e);
                        // reconnect WS
                        match bv_connect_authenticated_ws(&symbols).await {
                            Ok((new_write, new_read)) => {
                                println!("✅ Reconnected Bitvavo WS after send error");
                                write_sink = new_write;
                                read_stream = new_read;
                            }
                            Err(e) => {
                                eprintln!("Failed to reconnect WS: {:?}. Retrying in 3s...", e);
                                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                            }
                        }
                    }
                }

                msg = read_stream.next() => {
                    match msg {
                        Some(Ok(Message::Text(txt))) => {
                            if let Ok(value) = serde_json::from_str::<Value>(&txt) {
                                let action = value.get("action").and_then(|a| a.as_str());
                                let event = value.get("event").and_then(|e| e.as_str());

                                if matches!(action, Some("orders" | "privateCreateOrder" | "privateCancelOrder")) {
                                    update_order_status(strat_clone_outer.clone(), &value).await;
                                } else if event == Some("fill") {
                                    println!("💰 [FILL EVENT] Received fill");
                                    handle_fill(strat_clone_outer.clone(), &value).await;
                                }
                            } else {
                                eprintln!("⚠️ Failed to parse JSON: {}", txt);
                            }
                        }

                        Some(Ok(Message::Ping(payload))) => {
                            let _ = tx_clone_outer.lock().await.send(Message::Pong(payload));
                        }

                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            eprintln!("Bitvavo WS closed or failed, reconnecting...");
                            match bv_connect_authenticated_ws(&symbols).await {
                                Ok((new_write, new_read)) => {
                                    println!("✅ Reconnected Bitvavo WS");
                                    write_sink = new_write;
                                    read_stream = new_read;
                                }
                                Err(e) => {
                                    eprintln!("Failed to reconnect WS: {:?}. Retrying in 3s...", e);
                                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                                }
                            }
                        }

                        _ => {}
                    }
                }
            }
        }
    });

    tx_arc
}

/// Handle fills from Bitvavo private feed
pub async fn handle_fill(strat: Arc<Mutex<Strategy>>, value: &Value) {
    let mut strat = strat.lock().await;

    let side = value.get("side").and_then(|v| v.as_str());
    let amount_str = value.get("amount").and_then(|v| v.as_str());
    let price_str = value.get("price").and_then(|v| v.as_str());
    // let client_order_id = value.get("clientOrderId").and_then(|v| v.as_str());
    let client_order_id: String = value
        .get("clientOrderId")
        .and_then(|v| v.as_str())
        .unwrap_or("manual")
        .to_string();

    if let (Some(side), Some(amount_str), Some(price_str), client_order_id) =
        (side, amount_str, price_str, client_order_id)
    {
        match (amount_str.parse::<f64>(), price_str.parse::<f64>()) {
            (Ok(amount), Ok(price)) => {
                // Always update trade counts and position
                match side {
                    "buy" => {
                        strat.buy_trade_count += amount;
                        strat.avg_buy_price = if strat.buy_trade_count > 0.0 {
                            (strat.avg_buy_price * (strat.buy_trade_count - amount) + price * amount)
                                / strat.buy_trade_count
                        } else {
                            price
                        };
                    }
                    "sell" => {
                        strat.sell_trade_count += amount;
                        strat.avg_sell_price = if strat.sell_trade_count > 0.0 {
                            (strat.avg_sell_price * (strat.sell_trade_count - amount)
                                + price * amount)
                                / strat.sell_trade_count
                        } else {
                            price
                        };
                    }
                    _ => {}
                }

                strat.position += if side == "buy" { amount } else { -amount };

                // Update order status if it matches
                match side {
                    "buy" if strat.buy_order_id.as_deref() == Some(client_order_id.as_str()) => {
                        strat.buy_order_status = OrderStatus::Filled;
                        println!("[{}] BUY order {} filled", strat.symbol, client_order_id);
                    }
                    "sell" if strat.sell_order_id.as_deref() == Some(client_order_id.as_str()) => {
                        strat.sell_order_status = OrderStatus::Filled;
                        println!("[{}] SELL order {} filled", strat.symbol, client_order_id);
                    }
                    _ => {
                        println!(
                            "[{}] {} fill received for unmatched order id {}",
                            strat.symbol,
                            side.to_uppercase(),
                            client_order_id
                        );
                    }
                }

                println!(
                    "[{}] {} fill: amount = {}, price = {}, new position = {}, buy_count = {}, sell_count = {}, timestamp = {}",
                    strat.symbol,
                    side.to_uppercase(),
                    amount,
                    price,
                    strat.position,
                    strat.buy_trade_count,
                    strat.sell_trade_count,
                    Utc::now().to_rfc3339()
                );
            }
            _ => eprintln!(
                "[{}] ⚠️ Could not parse fill amount or price: {} / {}",
                strat.symbol, amount_str, price_str
            ),
        }
    } else {
        eprintln!("[{}] ⚠️ Malformed fill message: {}", strat.symbol, value);
    }
}



/// Update order status
pub async fn update_order_status(strat: Arc<Mutex<Strategy>>, value: &Value) {
    let mut strat = strat.lock().await;

    let action = value.get("action").and_then(|a| a.as_str());

    let (client_order_id, status_str, side_str) = if let Some(resp) = value.get("response") {
        (
            resp.get("clientOrderId").and_then(|v| v.as_str()),
            resp.get("status").and_then(|v| v.as_str()),
            resp.get("side").and_then(|v| v.as_str()),
        )
    } else {
        (
            value.get("clientOrderId").and_then(|v| v.as_str()),
            value.get("status").and_then(|v| v.as_str()),
            value.get("side").and_then(|v| v.as_str()),
        )
    };

    if let Some(client_order_id) = client_order_id {
        // Handle Cancel ACKs
        if action == Some("privateCancelOrder") && status_str.is_none() {
            if strat.buy_order_id.as_deref() == Some(client_order_id) {
                strat.buy_order_status = OrderStatus::Canceled;
                println!("[{}] BUY order {} cancellation acknowledged", strat.symbol, client_order_id);
            } else if strat.sell_order_id.as_deref() == Some(client_order_id) {
                strat.sell_order_status = OrderStatus::Canceled;
                println!("[{}] SELL order {} cancellation acknowledged", strat.symbol, client_order_id);
            } else {
                println!("[{}] Cancel ACK for untracked order {}", strat.symbol, client_order_id);
            }
            return;
        }

        if let (Some(status_str), Some(side_str)) = (status_str, side_str) {
            let order_status = match status_str {
                "new" => OrderStatus::Live,
                "canceled" => OrderStatus::Canceled,
                "pendingCancel" | "pending" => OrderStatus::PendingCancel,
                "filled" => OrderStatus::Filled,
                other => {
                    eprintln!("[{}] ⚠️ Unexpected order status: {}", strat.symbol, other);
                    OrderStatus::NoOrder
                }
            };

            match side_str {
                "buy" if strat.buy_order_id.as_deref() == Some(client_order_id) => {
                    strat.buy_order_status = order_status.clone();
                    println!("[{}] Updated BUY order {} to {:?} at {}", strat.symbol, client_order_id, order_status, Utc::now().to_rfc3339());
                }
                "sell" if strat.sell_order_id.as_deref() == Some(client_order_id) => {
                    strat.sell_order_status = order_status.clone();
                    println!("[{}] Updated SELL order {} to {:?} at {}", strat.symbol, client_order_id, order_status, Utc::now().to_rfc3339());
                }
                _ => {
                    eprintln!("[{}] ⚠️ Order update with unmatched clientOrderId={} side={:?}", strat.symbol, client_order_id, side_str);
                }
            }
        }
    } else {
        eprintln!("[{}] ⚠️ Order update without clientOrderId: {}", strat.symbol, value);
    }
}


/// Create HMAC-SHA256 signature and return as hex string
pub fn create_signature_hex(timestamp: i64, method: &str, path: &str, secret: &str) -> String {
    let message = format!("{}{}{}", timestamp, method, path);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");
    mac.update(message.as_bytes());
    let result = mac.finalize();
    let code_bytes = result.into_bytes();
    hex::encode(code_bytes)
}


/// Spawn a Bitvavo MARKET feed WS task
pub fn spawn_bitvavo_market_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) {
    tokio::spawn(async move {
        if let Ok((mut ws_stream, _)) = connect_async("wss://ws.bitvavo.com/v2/").await {
            println!("✅ Connected Bitvavo MARKET feed");

            // subscribe to book ticker for given symbols
            let subscribe_msg = serde_json::json!({
                "action": "subscribe",
                "channels": [{ "name": "book", "markets": symbols }]
            });
            if let Err(e) = ws_stream.send(WsMessage::Text(subscribe_msg.to_string())).await {
                eprintln!("❌ Failed to send subscription to Bitvavo: {:?}", e);
                return;
            }

            let (_write, mut read) = ws_stream.split();
            while let Some(msg) = read.next().await {
                if let Ok(WsMessage::Text(text)) = msg {
                    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_bitvavo(&text) {
                        let mut map = state.lock().await;
                        let entry = map.entry(format!("Bitvavo-{}", sym)).or_default();
                        entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);
                    }
                }
            }
        } else {
            eprintln!("❌ Failed to connect Bitvavo MARKET feed");
        }
    });
}