use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Mutex, time::sleep};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{StreamExt, SinkExt};
use serde_json::Value;
use url::Url;
use dotenvy::dotenv;

use crate::{
    structures::{OrderBook, Strategy, PriceState, OrderInfo},
    exchanges::asterdex::rest::AsterRest,
    exchanges::binance::perp::ws::calculate_open_orders_amount,
};

/// 🔌 Connect to Aster authenticated private WebSocket (user data stream)
pub async fn start_aster_ws_listener(
    _state: Arc<Mutex<HashMap<String, PriceState>>>,
    orders: Arc<Mutex<OrderBook>>,
    strat: Arc<Mutex<Strategy>>,
    rest_client: Arc<AsterRest>,
) {
    dotenv().ok();

    loop {
        println!("🎧 Requesting Aster listenKey...");

        // 1️⃣ Request listenKey via REST
        let listen_key_resp = match rest_client.signed_request("POST", "listenKey", vec![]).await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("❌ Failed to get listenKey: {}", e);
                sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        let json: Value = match serde_json::from_str(&listen_key_resp) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("❌ Invalid JSON from listenKey: {}", e);
                sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        let listen_key = json["listenKey"].as_str().unwrap_or_default().to_string();
        if listen_key.is_empty() {
            eprintln!("❌ Empty listenKey, retrying...");
            sleep(Duration::from_secs(5)).await;
            continue;
        }

        let ws_url = format!("wss://fstream.asterdex.com/ws/{}", listen_key);
        println!("🌐 Connecting to Aster private WS: {}", ws_url);

        // 2️⃣ Connect to WebSocket
        match connect_async(Url::parse(&ws_url).unwrap()).await {
            Ok((ws_stream, _)) => {
                println!("✅ Connected to Aster private WS!");
                let (mut write, mut read) = ws_stream.split();

                // 3️⃣ Spawn keepalive
                let rest_clone = rest_client.clone();
                let key_clone = listen_key.clone();
                tokio::spawn(async move {
                    loop {
                        sleep(Duration::from_secs(1800)).await;
                        match rest_clone.signed_request("PUT", "listenKey", vec![]).await {
                            Ok(_) => println!("💓 Refreshed listenKey ({})", key_clone),
                            Err(e) => eprintln!("⚠️ Failed to refresh listenKey: {}", e),
                        }
                    }
                });

                // 4️⃣ Read WS messages
                while let Some(msg) = read.next().await {
                    match msg {
                        Ok(Message::Text(text)) => {
                            if text.contains("ORDER_TRADE_UPDATE") {
                                handle_aster_execution(&text, orders.clone(), strat.clone()).await;
                            } else if text.contains("ACCOUNT_UPDATE") {
                                // account updates can be handled here if needed
                            }
                        }
                        Ok(Message::Ping(p)) => {
                            write.send(Message::Pong(p)).await.ok();
                        }
                        Ok(Message::Close(_)) => {
                            println!("⚠️ Aster WS closed — reconnecting...");
                            break;
                        }
                        Err(e) => {
                            eprintln!("❌ Aster WS error: {}", e);
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => eprintln!("❌ Failed to connect to Aster WS: {}", e),
        }

        println!("🔄 Reconnecting in 5s...");
        sleep(Duration::from_secs(5)).await;
    }
}

/// 🧩 Handle execution and status updates from Aster private WS
pub async fn handle_aster_execution(
    msg: &str,
    orders: Arc<Mutex<OrderBook>>,
    strat: Arc<Mutex<Strategy>>,
) {
    let parsed: Value = match serde_json::from_str(msg) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("❌ [AsterWS] JSON parse error: {}", e);
            return;
        }
    };

    let event_type = parsed.get("e").and_then(Value::as_str).unwrap_or("");
    if event_type != "ORDER_TRADE_UPDATE" {
        return;
    }

    let data = match parsed.get("o") {
        Some(v) => v,
        None => {
            eprintln!("⚠️ [AsterWS] Missing 'o' field: {}", msg);
            return;
        }
    };

    // === Extract fields safely ===
    let order_id = data
        .get("i")
        .and_then(Value::as_i64)
        .map(|v| v.to_string())
        .unwrap_or_else(|| "unknown".to_string());

    let client_order_id = data
        .get("c")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();

    let symbol = data.get("s").and_then(Value::as_str).unwrap_or("unknown");
    let status = data.get("X").and_then(Value::as_str).unwrap_or("UNKNOWN");
    let side = data.get("S").and_then(Value::as_str).unwrap_or("UNKNOWN");
    let qty = data
        .get("q")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    let price = data
        .get("p")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);

    match status {
        // --------------------------
        // NEW
        // --------------------------
        "NEW" => {
            let mut map = orders.lock().await;

            // Ignore late NEW events for already cancelled orders
            if let Some(local_order) = map.orders.get_mut(&client_order_id) {
                if local_order.status == "CANCELLED" {
                    println!(
                        "🕒 [Aster] [{}] Ignoring late NEW for cancelled {}",
                        symbol, client_order_id
                    );
                    return;
                }

                local_order.id = order_id.clone();
                local_order.status = "NEW".into();
                local_order.inflight = false; // ✅ amend done
                println!(
                    "🟢 [Aster] [{}] Confirmed {} ({}) → {} {:.4} @ {:.2}",
                    symbol, client_order_id, order_id, side, qty, price
                );
            } else {
                println!(
                    "⚠️ [Aster] [{}] Local order {} not found — pls check with the exchange for number of orders",
                    symbol, client_order_id
                );
            }
        }

        // --------------------------
        // FILLED
        // --------------------------
        "FILLED" => {
            let exec_qty = data
                .get("z")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);
        
            // Update position
            {
                let mut strat = strat.lock().await;
                match side {
                    "BUY" => strat.current_position += exec_qty,
                    "SELL" => strat.current_position -= exec_qty,
                    _ => {}
                }
        
                println!(
                    "📈 [{}] Updated position → {:.4} after {} fill of {:.4}",
                    symbol, strat.current_position, side, exec_qty
                );
            }
        
            // Update local order and remove it
            {
                let mut map = orders.lock().await;
                if let Some(order) = map.orders.get_mut(&client_order_id) {
                    order.update_fill(exec_qty);
                    order.inflight = false;
                    println!(
                        "✅ [{}] Marked {} as FILLED ({} {:.4} @ {:.2})",
                        symbol, client_order_id, side, exec_qty, price
                    );
                } else {
                    println!("⚠️ [{}] FILLED for unknown order {}", symbol, client_order_id);
                }
            }
        
            // 🧹 Remove the order after full fill
            remove_and_update(symbol, &client_order_id, orders, strat).await;
        }
        

        // --------------------------
        // PARTIALLY FILLED
        // --------------------------
        "PARTIALLY_FILLED" => {
            let exec_qty = data
                .get("z")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);

            let mut map = orders.lock().await;
            if let Some(order) = map.orders.get_mut(&client_order_id) {
                order.update_fill(exec_qty);
                order.inflight = false;
            }

            let mut strat = strat.lock().await;
            match side {
                "BUY" => strat.current_position += exec_qty,
                "SELL" => strat.current_position -= exec_qty,
                _ => {}
            }

            println!(
                "🧩 [{}] Partial fill → position now {:.4} ({} +{:.4})",
                symbol, strat.current_position, side, exec_qty
            );
        }

        // --------------------------
        // CANCELED / EXPIRED
        // --------------------------
        "CANCELED" | "EXPIRED" => {
            println!(
                "🚫 [Aster] [{}] Order {} {}",
                symbol,
                client_order_id,
                if status == "CANCELED" {
                    "canceled"
                } else {
                    "expired (POST_ONLY reject)"
                }
            );
            remove_and_update(symbol, &client_order_id, orders, strat).await;
        }

        _ => println!(
            "ℹ️ [Aster] [{}] Unhandled status '{}' for order {}",
            symbol, status, client_order_id
        ),
    }
}

/// 🧹 Remove order after full fill or cancel, then update totals
async fn remove_and_update(
    symbol: &str,
    client_order_id: &str,
    orders: Arc<Mutex<OrderBook>>,
    strat: Arc<Mutex<Strategy>>,
) {
    let mut map = orders.lock().await;

    if let Some(mut order) = map.orders.remove(client_order_id) {
        order.inflight = false;
        println!("📂 [{}] Removed order {} from book", symbol, client_order_id);
    }

    drop(map);

    let (buy_total, sell_total) = calculate_open_orders_amount(orders.clone()).await;
    let mut s = strat.lock().await;
    s.buy_orders_total = buy_total;
    s.sell_orders_total = sell_total;

    println!(
        "📊 [{}] Totals after update → 🟢 BUY={:.4} | 🔴 SELL={:.4}",
        symbol, buy_total, sell_total
    );
}
