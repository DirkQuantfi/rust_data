
use chrono::Local; // for Local::now() and formatting
use futures::channel::mpsc::UnboundedSender; // for the WS sender
use serde_json; // for building cancel requests and serializing orders
use std::time::{Duration, Instant}; // for timeouts and order aging
use tokio_tungstenite::tungstenite::Message; // for WS messages
use uuid::Uuid; // for generating clientOrderId

// Your own crate types
use crate::structures::{Strategy, PriceState} 
use anyhow::Result; // for error handling

/// Updates buy/sell orders based on theoretical prices using channel-based WS writer
pub async fn update_orders_to_theo(
    mut strat: Strategy,
    ws_writer_tx: &UnboundedSender<Message>,
) -> Result<Strategy> {
    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");

    let timeout = Duration::from_millis(500);

    // ===== BUY ORDER =====
    if strat.buy_order_status == OrderStatus::PendingNew {
        if let Some(sent_at) = strat.buy_sent_at {
            if Instant::now().duration_since(sent_at) > timeout {
                println!("[{}][{}] ⚠️ Buy order pending too long, resetting status", now, strat.symbol);
                strat.buy_order_status = OrderStatus::NoOrder;
            }
        }
    }

    let buy_price_changed = ((strat.theo_bid - strat.buy_order_p).abs() / strat.theo_bid) > strat.retention;

    if buy_price_changed && strat.buy_order_status != OrderStatus::PendingNew {
        if let Some(order_id) = &strat.buy_order_id {
            // Cancel existing buy order
            let cancel_req = serde_json::json!({
                "action": "privateCancelOrder",
                "market": format!("{}-{}", strat.symbol, strat.fx),
                "clientOrderId": order_id,
                "operatorId": 30001,
            });
            if let Err(e) = ws_writer_tx.send(Message::Text(cancel_req.to_string())) {
                eprintln!("[{}][{}] Failed to send cancel: {:?}", now, strat.symbol, e);
            } else {
                strat.buy_order_status = OrderStatus::PendingCancel;
                println!("[{}][{}] Sent cancel for buy order {} (clientOrderId={})", now, strat.symbol, strat.buy_order_p, order_id);
            }
        }

        strat.buy_order_p = (strat.theo_bid * 10f64.powi(strat.decimals as i32)).round() / 10f64.powi(strat.decimals as i32);

        let client_order_id_buy = Uuid::new_v4().to_string();
        let buy_order = CreateOrder {
            action: "privateCreateOrder",
            request_id: 1,
            market: format!("{}-{}", strat.symbol, strat.fx),
            side: "buy",
            orderType: "limit",
            amount: Some(&strat.size.to_string()),
            amountQuote: None,
            price: Some(strat.buy_order_p.to_string()),
            timeInForce: Some("GTC"),
            client_order_id: Some(&client_order_id_buy),
            operator_id: Some(30001),
        };
        let buy_order_json = serde_json::to_string(&buy_order)?;
        if let Err(e) = ws_writer_tx.send(Message::Text(buy_order_json)) {
            eprintln!("[{}][{}] Failed to send new buy order: {:?}", now, strat.symbol, e);
        } else {
            strat.buy_order_id = Some(client_order_id_buy.clone());
            strat.buy_order_status = OrderStatus::PendingNew;
            strat.buy_sent_at = Some(Instant::now());
            println!("[{}][{}] Sent new buy order at {} (clientOrderId={})", now, strat.symbol, strat.buy_order_p, client_order_id_buy);
        }
    }

    // ===== SELL ORDER =====
    if strat.sell_order_status == OrderStatus::PendingNew {
        if let Some(sent_at) = strat.sell_sent_at {
            if Instant::now().duration_since(sent_at) > timeout {
                println!("[{}][{}] ⚠️ Sell order pending too long, resetting status", now, strat.symbol);
                strat.sell_order_status = OrderStatus::NoOrder;
            }
        }
    }

    let sell_price_changed = ((strat.theo_ask - strat.sell_order_p).abs() / strat.theo_ask) > strat.retention;

    if sell_price_changed && strat.sell_order_status != OrderStatus::PendingNew {
        if let Some(order_id) = &strat.sell_order_id {
            // Cancel existing sell order
            let cancel_req = serde_json::json!({
                "action": "privateCancelOrder",
                "market": format!("{}-{}", strat.symbol, strat.fx),
                "clientOrderId": order_id,
                "operatorId": 30001,
            });
            if let Err(e) = ws_writer_tx.send(Message::Text(cancel_req.to_string())) {
                eprintln!("[{}][{}] Failed to send cancel: {:?}", now, strat.symbol, e);
            } else {
                strat.sell_order_status = OrderStatus::PendingCancel;
                println!("[{}][{}] Sent cancel for sell order {} (clientOrderId={})", now, strat.symbol, strat.sell_order_p, order_id);
            }
        }

        strat.sell_order_p = (strat.theo_ask * 10f64.powi(strat.decimals as i32)).round() / 10f64.powi(strat.decimals as i32);

        let client_order_id_sell = Uuid::new_v4().to_string();
        let sell_order = CreateOrder {
            action: "privateCreateOrder",
            request_id: 2,
            market: format!("{}-{}", strat.symbol, strat.fx),
            side: "sell",
            orderType: "limit",
            amount: Some(&strat.size.to_string()),
            amountQuote: None,
            price: Some(strat.sell_order_p.to_string()),
            timeInForce: Some("GTC"),
            client_order_id: Some(&client_order_id_sell),
            operator_id: Some(30001),
        };
        let sell_order_json = serde_json::to_string(&sell_order)?;
        if let Err(e) = ws_writer_tx.send(Message::Text(sell_order_json)) {
            eprintln!("[{}][{}] Failed to send new sell order: {:?}", now, strat.symbol, e);
        } else {
            strat.sell_order_id = Some(client_order_id_sell.clone());
            strat.sell_order_status = OrderStatus::PendingNew;
            strat.sell_sent_at = Some(Instant::now());
            println!("[{}][{}] Sent new sell order at {} (clientOrderId={})", now, strat.symbol, strat.sell_order_p, client_order_id_sell);
        }
    }

    Ok(strat)
}