use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use futures_util::stream::SplitSink;
use hmac::{Hmac, Mac};
use once_cell::sync::Lazy;
use sha2::Sha256;
use serde_json::json;
use std::env;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::{timeout, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use url::Url;
use futures_util::Sink;
use chrono::Local; 


use serde::Serialize;
use tokio::task;

use serde_json::Value;

use crate::exchanges::bitvavo::types::AuthMessage;
use crate::structures::{Strategy, OrderStatus};

use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};


/// Type alias for the WebSocket stream
pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Type alias for HMAC-SHA256
type HmacSha256 = Hmac<Sha256>;

/// Spawn a writer channel task for sending WS messages
pub fn spawn_writer_channel(
    write_sink: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
) -> Arc<Mutex<UnboundedSender<Message>>> {
    let (tx, mut rx) = unbounded_channel::<Message>();
    let tx_arc = Arc::new(Mutex::new(tx));

    tokio::spawn({
        let mut write_sink = write_sink;
        async move {
            while let Some(msg) = rx.recv().await {
                if let Err(e) = write_sink.send(msg).await {
                    eprintln!("Bitvavo WS send error: {:?}", e);
                    break; // TODO: implement reconnect logic
                }
            }
        }
    });

    tx_arc
}

/// Connect, authenticate, subscribe, and set up Bitvavo private feed with a writer channel
pub async fn bv_connect_authenticate_and_privatefeed_channel(
    symbols: &[String],
    strat: Arc<Mutex<Strategy>>,
) -> Result<Arc<Mutex<UnboundedSender<Message>>>> {
    dotenv::dotenv().ok();
    let api_key = std::env::var("BITVAVO_KEY")?;
    let api_secret = std::env::var("BITVAVO_SECRET")?;

    // Timestamp & signature
    let timestamp = Utc::now().timestamp_millis();
    let signature = create_signature_hex(timestamp, "GET", "/v2/websocket", &api_secret);

    // Connect WS
    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    let (ws_stream, _) = tokio_tungstenite::connect_async(url).await?;
    println!("✅ Bitvavo WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    // --- Authenticate ---
let auth_msg = AuthMessage {
    action: "authenticate",
    key: &api_key,
    signature: &signature,
    timestamp,
    window: Some(10_000),
};
let auth_json = serde_json::to_string(&auth_msg)?;
println!("Sending auth message: {}", auth_json);

// Move `write` into an async block to send
write.send(Message::Text(auth_json.clone())).await?;

// Wait for auth response
if let Some(msg) = read.next().await {
    println!("Received auth response: {:?}", msg?);
}

// --- Subscribe to private channels ---
let symbol_slices: Vec<&str> = symbols.iter().map(|s| s.as_str()).collect();
let sub = SubscribeMessage {
    action: "subscribe",
    channels: vec![Channel { name: "account", markets: symbol_slices }],
};
let sub_json = serde_json::to_string(&sub)?;
println!("Sending subscribe message: {}", sub_json);

// Send using the same `write` sink (still owned)
write.send(Message::Text(sub_json.clone())).await?;

// Wait for subscribe response
if let Some(msg) = read.next().await {
    println!("Received subscribe response: {:?}", msg?);
}

    // --- Spawn writer channel ---
    let ws_writer_tx = spawn_writer_channel(write);

    // --- Spawn private feed reader ---
    spawn_bitvavo_private_feed_channel(read, ws_writer_tx.clone(), strat);

    Ok(ws_writer_tx)
}



/// Spawns a dedicated task that owns the sink and sends messages from a channel
pub fn spawn_bitvavo_ws_writer<S>(
    sink: SplitSink<S, Message>
) -> UnboundedSender<Message>
where
    S: Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin + Send + 'static,
{
    let (tx, mut rx) = unbounded_channel::<Message>();

    tokio::spawn(async move {
        let mut sink = sink;
        while let Some(msg) = rx.recv().await {
            if let Err(e) = sink.send(msg).await {
                eprintln!("❌ Bitvavo WS send error: {:?}", e);
                break;
            }
        }
        println!("⚠️ Bitvavo WS writer task exited");
    });

    tx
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

/// Send Bitvavo WebSocket authentication message
pub async fn bv_send_auth_message(
    write: &mut futures_util::stream::SplitSink<WsStream, Message>,
    api_key: &str,
    signature: &str,
    timestamp: i64,
    window_ms: Option<u64>,
) -> Result<()> {
    let auth_msg = AuthMessage {
        action: "authenticate",
        key: api_key,
        signature,
        timestamp,
        window: window_ms,
    };

    let auth_json = serde_json::to_string(&auth_msg)?;
    println!("Sending auth message: {}", auth_json);

    write.send(Message::Text(auth_json)).await?;
    Ok(())
}

/// Connect to Bitvavo WebSocket and return (write, read) split
pub async fn bv_connect_ws() -> Result<(
    futures_util::stream::SplitSink<WsStream, Message>,
    futures_util::stream::SplitStream<WsStream>
)> {
    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    let (ws_stream, _) = connect_async(url).await?;
    println!("✅ WebSocket connected");
    Ok(ws_stream.split())
}


// Global operator_id
pub static OPERATOR_ID: Lazy<u64> = Lazy::new(|| {
    env::var("BITVAVO_OPERATOR_ID")
        .unwrap_or_else(|_| "30001".to_string())
        .parse()
        .unwrap_or(30001)
});

pub async fn bv_connect_authenticate_and_privatefeed(
    symbols: &[String]
) -> Result<(
    futures_util::stream::SplitSink<WsStream, Message>,
    futures_util::stream::SplitStream<WsStream>,
)> {
    dotenv::dotenv().ok(); // Load .env variables
    let api_key = env::var("BITVAVO_KEY")?;
    let api_secret = env::var("BITVAVO_SECRET")?;

    // Timestamp & signature
    let timestamp = Utc::now().timestamp_millis();
    let signature = create_signature_hex(timestamp, "GET", "/v2/websocket", &api_secret);

    // Connect
    let (mut write, mut read) = bv_connect_ws().await?;

    // Authenticate
    bv_send_auth_message(&mut write, &api_key, &signature, timestamp, Some(10_000)).await?;

    // Wait for auth response
    if let Some(msg) = read.next().await {
        println!("Received auth response: {:?}", msg?);
        
    }
    
    // Convert Vec<String> -> Vec<&str> for the channel struct
    let symbol_slices: Vec<&str> = symbols.iter().map(|s| s.as_str()).collect();

    // Create subscription for private channels dynamically
    let sub = SubscribeMessage {
        action: "subscribe",
        channels: vec![
            Channel { name: "account", markets: symbol_slices.clone() },
        ],
    };

    let sub_json = serde_json::to_string(&sub)?;
    println!("Sending subscribe: {}", sub_json);
    write.send(Message::Text(sub_json)).await?;

    // Wait for auth response
    if let Some(msg) = read.next().await {
        println!("Received subscribe private feed response: {:?}", msg?);
        
    }
    Ok((write, read))
}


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


/// Spawn a Bitvavo private feed reader task
pub fn spawn_bitvavo_private_feed_channel(
    mut ws_read_bv: impl futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin
        + Send
        + 'static,
    ws_writer_tx: Arc<Mutex<tokio::sync::mpsc::UnboundedSender<Message>>>,
    strat: Arc<Mutex<Strategy>>,
) {
    tokio::spawn(async move {
        while let Some(msg) = ws_read_bv.next().await {
            match msg {
                Ok(Message::Text(txt)) => {
                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&txt) {
                        let mut s = strat.lock().await;

                        // Check for order messages
                        let action = value.get("action").and_then(|a| a.as_str());
                        let is_order_msg = matches!(
                            action,
                            Some("orders" | "privateCreateOrder" | "privateCancelOrder")
                        ) || value.get("event").and_then(|e| e.as_str()) == Some("order");

                        if is_order_msg {
                            update_order_status(&mut s, &value).await;
                        } else if value.get("event").and_then(|e| e.as_str()) == Some("fill") {
                            handle_fill(&mut s, &value).await;
                        } else if let Some(action) = value.get("action").and_then(|a| a.as_str()) {
                            match action {
                                "balances" => println!("📥 Balance update: {}", txt),
                                "account" => println!("📥 Account update: {}", txt),
                                other => eprintln!("⚠️ [{}] Unexpected action {}: {}", s.symbol, other, txt),
                            }
                        } else {
                            eprintln!("⚠️ [{}] Unrecognized message: {}", s.symbol, txt);
                        }
                    } else {
                        eprintln!("⚠️ Failed to parse WS text as JSON: {}", txt);
                    }
                }

                Ok(Message::Ping(payload)) => {
                    println!("📡 Received Ping: {:?}", payload);
                    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
                    println!("📶 Ping received at {}", now);
                    // Optionally you could still respond here using ws_writer_tx if needed
                }

                Ok(Message::Close(frame)) => {
                    println!("Bitvavo WS closed: {:?}", frame);
                    break;
                }

                Ok(other) => eprintln!("⚠️ Non-text WS message: {:?}", other),

                Err(e) => {
                    eprintln!("❌ Bitvavo WS error: {:?}", e);
                    break;
                }
            }
        }
    });
}

/// Update order status based on the private feed message
pub async fn update_order_status(
    strat: &mut Strategy,
    value: &serde_json::Value,
) {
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
        // --- Handle Cancel ACKs ---
        if action == Some("privateCancelOrder") && status_str.is_none() {
            if strat.buy_order_id.as_deref() == Some(client_order_id) {
                strat.buy_order_status = OrderStatus::Canceled;
                println!(
                    "[{}] BUY order {} cancellation acknowledged",
                    strat.symbol, client_order_id
                );
            } else if strat.sell_order_id.as_deref() == Some(client_order_id) {
                strat.sell_order_status = OrderStatus::Canceled;
                println!(
                    "[{}] SELL order {} cancellation acknowledged",
                    strat.symbol, client_order_id
                );
            } else {
                println!(
                    "[{}] Cancel ACK for untracked order {}",
                    strat.symbol, client_order_id
                );
            }
            return;
        }

        // --- Handle normal status updates ---
        if let (Some(status_str), Some(side_str)) = (status_str, side_str) {
            let order_status = match status_str {
                "new" => OrderStatus::Live,
                "canceled" => OrderStatus::Canceled,
                "pendingCancel" | "pending" => OrderStatus::PendingCancel,
                "filled" => OrderStatus::Filled,
                other => {
                    eprintln!("⚠️ [{}] Unexpected order status: {}", strat.symbol, other);
                    OrderStatus::NoOrder
                }
            };

            match side_str {
                "buy" if strat.buy_order_id.as_deref() == Some(client_order_id) => {
                    strat.buy_order_status = order_status.clone();
                    println!(
                        "[{}] Updated BUY order {} to {:?}",
                        strat.symbol, client_order_id, order_status
                    );

                    // ✅ Log network latency if order is Live
                    if order_status == OrderStatus::Live {
                        if let Some(sent_at) = strat.buy_sent_at {
                            let latency = sent_at.elapsed();
                            println!(
                                "[{}] BUY order {} became Live, network latency: {} ms",
                                strat.symbol,
                                client_order_id,
                                latency.as_millis()
                            );
                        }
                    }
                }

                "sell" if strat.sell_order_id.as_deref() == Some(client_order_id) => {
                    strat.sell_order_status = order_status.clone();
                    println!(
                        "[{}] Updated SELL order {} to {:?}",
                        strat.symbol, client_order_id, order_status
                    );

                    // ✅ Log network latency if order is Live
                    if order_status == OrderStatus::Live {
                        if let Some(sent_at) = strat.sell_sent_at {
                            let latency = sent_at.elapsed();
                            println!(
                                "[{}] SELL order {} became Live, network latency: {} ms",
                                strat.symbol,
                                client_order_id,
                                latency.as_millis()
                            );
                        }
                    }
                }

                _ => {
                    eprintln!(
                        "⚠️ [{}] Order update with unmatched clientOrderId={} side={:?}",
                        strat.symbol, client_order_id, side_str
                    );
                }
            }
        }
    } else {
        eprintln!("⚠️ [{}] Order update without clientOrderId: {}", strat.symbol, value);
    }
}






/// Handle fill events
pub async fn handle_fill(strat: &mut Strategy, value: &serde_json::Value) {
    if let (Some(side), Some(amount_str), Some(client_order_id)) = (
        value.get("side").and_then(|v| v.as_str()),
        value.get("amount").and_then(|v| v.as_str()),
        value.get("clientOrderId").and_then(|v| v.as_str()),
    ) {
        if let Ok(amount) = amount_str.parse::<f64>() {
            match side {
                "buy" if strat.buy_order_id.as_deref() == Some(client_order_id) => {
                    strat.buy_trade_count += amount;
                    strat.position += amount;
                    strat.buy_order_status = OrderStatus::Filled;
                    println!("[{}] BUY fill: amount = {}, new position = {}", strat.symbol, amount, strat.position);
                }
                "sell" if strat.sell_order_id.as_deref() == Some(client_order_id) => {
                    strat.sell_trade_count += amount;
                    strat.position -= amount;
                    strat.sell_order_status = OrderStatus::Filled;
                    println!("[{}] SELL fill: amount = {}, new position = {}", strat.symbol, amount, strat.position);
                }
                _ => {
                    eprintln!("⚠️ [{}] Fill with unmatched clientOrderId={} side={} amount={}", strat.symbol, client_order_id, side, amount);
                }
            }
        } else {
            eprintln!("⚠️ [{}] Could not parse fill amount: {}", strat.symbol, amount_str);
        }
    } else {
        eprintln!("⚠️ [{}] Malformed fill message: {}", strat.symbol, value);
    }
}

/// Respond to ping with pong
pub async fn respond_to_ping<S>(
    ws_write: &Arc<Mutex<SplitSink<S, Message>>>,
    payload: Vec<u8>,
) where
    S: Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin + Send,
{
    println!("🔔 Received Ping: {:?}", payload);
    let mut write = ws_write.lock().await;
    if let Err(e) = write.send(Message::Pong(payload)).await {
        eprintln!("❌ Failed to send Pong: {}", e);
    }
}