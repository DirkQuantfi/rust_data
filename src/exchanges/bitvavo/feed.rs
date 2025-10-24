use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::Strategy;
use crate::structures::orders::{OrderBook, OrderInfo, OrderStatus};

// 🧩 toggle this to true if you want to see new/cancel/etc. in logs
const LOG_STATUS_CHANGES: bool = false;

/// 🚦 Bitvavo WebSocket message router (entry point)
pub async fn handle_bitvavo_message(
    value: Value,
    strat: Arc<Mutex<Strategy>>,
    orders: Arc<Mutex<OrderBook>>,
) {
    if let Some(action) = value.get("action").and_then(|v| v.as_str()) {
        match action {
            "privateCreateOrder" | "privateUpdateOrder" | "privateCancelOrder" => {
                update_order_status(value, strat, orders).await;
            }
            _ => {}
        }
        return;
    }

    if value.get("response").is_some() {
        update_order_status(value, strat, orders).await;
    }
}

/// 🧾 Unified Bitvavo order + inline fills handler
pub async fn update_order_status(
    value: Value,
    strat: Arc<Mutex<Strategy>>,
    orders: Arc<Mutex<OrderBook>>,
) {
    // 1️⃣ Handle Bitvavo error messages
    if let Some(err_code) = value.get("errorCode").and_then(|v| v.as_i64()) {
        handle_bitvavo_error(err_code, &value, &orders).await;
        return;
    }

    // 2️⃣ Extract fields
    let resp = value.get("response").unwrap_or(&value);
    let client_id = resp.get("clientOrderId").and_then(|v| v.as_str());
    let order_id = resp.get("orderId").and_then(|v| v.as_str());
    let status_str = resp.get("status").and_then(|v| v.as_str());
    let side = resp.get("side").and_then(|v| v.as_str()).unwrap_or("");
    let action = value.get("action").and_then(|v| v.as_str()).unwrap_or("");

    // 3️⃣ Map Bitvavo status → internal
    let parsed_status = match status_str {
        Some("new") => OrderStatus::Live,
        Some("filled") => OrderStatus::Filled,
        Some("partiallyFilled") => OrderStatus::PartiallyFilled,
        Some("canceled") | Some("cancelled") => OrderStatus::Canceled,
        Some("pending") | Some("pendingCancel") => OrderStatus::PendingCancel,
        _ if action == "privateCancelOrder" => OrderStatus::Canceled,
        _ => OrderStatus::Other,
    };

    // 4️⃣ Find or create local order
    let mut ob = orders.lock().await;
    let mut key_cid: Option<String> = client_id.map(|s| s.to_string());

    if key_cid.is_none() {
        if let Some(oid) = order_id {
            if let Some((cid_found, _)) = ob.orders.iter().find(|(_, o)| o.id == oid) {
                key_cid = Some(cid_found.clone());
            }
        }
    }

    if let Some(cid) = key_cid {
        if !ob.orders.contains_key(&cid) {
            let mut info = OrderInfo::default();
            info.client_order_id = cid.clone();
            if let Some(oid) = order_id {
                info.id = oid.to_string();
            }
            if let Some(s) = resp.get("market").and_then(|v| v.as_str()) {
                info.symbol = s.split('-').next().unwrap_or("").to_string();
            }
            if !side.is_empty() {
                info.side = side.to_string();
            }
            ob.orders.insert(cid.clone(), info);
        }

        let order = ob.orders.get_mut(&cid).unwrap();

        if let Some(px_str) = resp.get("price").and_then(|v| v.as_str()) {
            if let Ok(px) = px_str.parse::<f64>() {
                order.price = px;
                order.intent_price = px;
            }
        }
        if let Some(qty_str) = resp.get("amount").and_then(|v| v.as_str()) {
            if let Ok(qty) = qty_str.parse::<f64>() {
                order.qty = qty;
            }
        }

        // 5️⃣ Handle status changes (optionally logged)
        match parsed_status {
            OrderStatus::Live | OrderStatus::New | OrderStatus::PendingNew => {
                order.inflight = false;
                order.status = "NEW".to_string();
                if LOG_STATUS_CHANGES {
                    println!(
                        "✅ [{}] {} order confirmed NEW @ {:.2}",
                        order.symbol, order.side, order.price
                    );
                }
            }

            OrderStatus::Canceled => {
                order.inflight = false;
                order.status = "CANCELLED".to_string();
                if LOG_STATUS_CHANGES {
                    println!(
                        "❌ [{}] {} order canceled @ {:.2}",
                        order.symbol, order.side, order.price
                    );
                }
            }

            OrderStatus::Filled | OrderStatus::PartiallyFilled => {
                handle_fills_and_pnl(resp, side, &cid, &mut ob, &strat).await;
            }

            _ => {}
        }
    }
}

//
// ─── Bitvavo Error 240 (No Active Order Found) ──────────────────────────────
//
async fn handle_bitvavo_error(err_code: i64, value: &Value, orders: &Arc<Mutex<OrderBook>>) {
    if err_code != 240 {
        return;
    }

    let mut ob = orders.lock().await;

    if let Some(cid) = value.get("clientOrderId").and_then(|v| v.as_str()) {
        if let Some(o) = ob.orders.get_mut(cid) {
            if let Some(global_client) = BITVAVO_CLIENT.get() {
                let client = global_client.clone();
                let market_s = format!("{}-EUR", o.symbol.to_uppercase());
                let cid_s = cid.to_string();
                tokio::spawn(async move {
                    let mut c = client.lock().await;
                    let _ = c.cancel_order(&market_s, &cid_s).await;
                });
            }

            o.status = "CANCELLED".into();
            o.inflight = false;
        }
    } else {
        for (_, o) in ob.orders.iter_mut() {
            if o.inflight && o.age() > Duration::from_secs(2) {
                o.status = "CANCELLED".into();
                o.inflight = false;
            }
        }
    }
}

//
// ─── Inline Fills + PnL Update ─────────────────────────────────────────────
//
async fn handle_fills_and_pnl(
    resp: &Value,
    side: &str,
    cid: &str,
    ob: &mut tokio::sync::MutexGuard<'_, OrderBook>,
    strat: &Arc<Mutex<Strategy>>,
) {
    let fills = match resp.get("fills").and_then(|v| v.as_array()) {
        Some(f) if !f.is_empty() => f,
        _ => return,
    };

    let mut strat = strat.lock().await;

    for fill in fills {
        let fill_qty = fill
            .get("amount").and_then(|v| v.as_str()).unwrap_or("0")
            .parse::<f64>().unwrap_or(0.0);
        let price = fill
            .get("price").and_then(|v| v.as_str()).unwrap_or("0")
            .parse::<f64>().unwrap_or(0.0);
        let fee = fill
            .get("fee").and_then(|v| v.as_str()).unwrap_or("0")
            .parse::<f64>().unwrap_or(0.0);

        if let Some(order) = ob.orders.get_mut(cid) {
            order.update_fill(fill_qty);
            order.inflight = false;

            // mark last trade price
            strat.price = price;
            let pos_before = strat.current_position;

            if side.eq_ignore_ascii_case("buy") {
                // --- Weighted average buy price ---
                let prev_buy_qty = strat.buy_trade_count; // now cumulative qty
                let new_buy_qty = prev_buy_qty + fill_qty;

                strat.avg_buy_price = if prev_buy_qty > 0.0 {
                    (strat.avg_buy_price * prev_buy_qty + price * fill_qty) / new_buy_qty
                } else {
                    price
                };
                strat.buy_trade_count = new_buy_qty;

                // Update position
                strat.current_position += fill_qty;
                strat.pos = strat.current_position;

                // Update PnL (mark-to-market at latest trade price)
                strat.pnl = strat.pos * (strat.price - strat.avg_buy_price);
            } 
            else if side.eq_ignore_ascii_case("sell") {
                // --- Weighted average sell price ---
                let prev_sell_qty = strat.sell_trade_count; // now cumulative qty
                let new_sell_qty = prev_sell_qty + fill_qty;

                strat.avg_sell_price = if prev_sell_qty > 0.0 {
                    (strat.avg_sell_price * prev_sell_qty + price * fill_qty) / new_sell_qty
                } else {
                    price
                };
                strat.sell_trade_count = new_sell_qty;

                // Update position
                strat.current_position -= fill_qty;
                strat.pos = strat.current_position;

                // Update PnL (mark-to-market at latest trade price)
                strat.pnl = strat.pos * (strat.price - strat.avg_buy_price);
            }

            println!(
                "💰 [{}] {} {:.4} @ {:.2} (fee {:.4}) → pos={:.4}, avg_buy={:.2}, avg_sell={:.2}, pnl={:.6}",
                order.symbol, side, fill_qty, price, fee,
                strat.pos, strat.avg_buy_price, strat.avg_sell_price, strat.pnl
            );
        }
    }
}
