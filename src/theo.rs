use crate::structures::{Strategy, PriceState}; // import your structs
use std::sync::Arc;                              // import Arc
use tokio::sync::Mutex;                          // async-friendly Mutex
use std::collections::HashMap;                  // import HashMap
use chrono::Local;                               // for timestamp formatting
use crate::exchanges::bitvavo::types::CreateOrder;
use std::env;
use tokio_tungstenite::tungstenite::Message; // Ws Message
use tokio_tungstenite::{WebSocketStream, MaybeTlsStream};
use tokio::net::TcpStream;
use futures_util::stream::SplitSink;
use futures_util::SinkExt;
use anyhow::Result;
use uuid::Uuid;
use crate::structures::OrderStatus;
use std::cmp::max;
use std::time::{Instant, Duration};
use tokio::sync::mpsc::UnboundedSender;




/// Computes theoretical bid/ask based on current market data
pub async fn update_theo(
    mut strat: Strategy,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) -> Strategy {
    let map = state.lock().await;

    let binance_key = format!("{}-{}USDT", strat.primary, strat.symbol);
    let eur_key = "Spot-EURUSDT".to_string();
    let bitvavo_key = format!("Bitvavo-{}-EUR", strat.symbol);

    if let (Some(binance), Some(eur), Some(bitvavo)) =
        (map.get(&binance_key), map.get(&eur_key), map.get(&bitvavo_key))
    {
        if let (
            Some((binance_bid, _, binance_ask, _, _)),
            Some((eur_bid, _, eur_ask, _, _)),
            Some((bitvavo_bid, _, bitvavo_ask, _, _)),
        ) = (binance.buffer.back(), eur.buffer.back(), bitvavo.buffer.back())
        {
            strat.bid = *bitvavo_bid;
            strat.ask = *bitvavo_ask;

            // strat.pos_skew = strat.skew_per_sz * (strat.desired_position - strat.position) / strat.size;
            strat.pos_skew = strat.position/strat.max_position;

            strat.theo_bid = (binance_bid / eur_bid) * (1.0 - (strat.bid_offset * (1.0 + strat.pos_skew)));
            strat.theo_ask = (binance_ask / eur_ask) * (1.0 - (strat.sell_offset * (1.0 + strat.pos_skew)));

            // strat.theo_bid = (binance_bid / eur_ask) * (1.0 - strat.bid_offset) * (1.0 + strat.pos_skew);
            // strat.theo_ask = (binance_ask / eur_bid) * (1.0 + strat.sell_offset) * (1.0 + strat.pos_skew);
        }
    }

    strat
}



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

    if buy_price_changed && strat.buy_order_status != OrderStatus::PendingNew  {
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

        if strat.position < strat.max_position {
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
        } else {
            println!("[{}][{}] Not quoting bid ->  maximum long position {} / {} ", now, strat.symbol, strat.position, strat.max_position);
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

        if strat.position > -strat.max_position {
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
        } else {
            println!("[{}][{}] Not quoting ask ->  maximum short position {} / {} ", now, strat.symbol, strat.position, strat.max_position);
        }
    }

    Ok(strat)
}

    /// Updates buy/sell orders based on theoretical prices using channel-based WS writer
pub async fn update_orders_to_theo_old(
    mut strat: Strategy,
    ws_writer_tx: &UnboundedSender<Message>, // <-- channel sender instead of SplitSink
) -> Result<Strategy> {
    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");

    // ===== BUY ORDER =====

    let timeout = Duration::from_secs(1);
    
    if strat.buy_order_status == OrderStatus::PendingNew {
        if let Some(sent_at) = strat.buy_sent_at {
            if Instant::now().duration_since(sent_at) > timeout {
                println!("Buy order has been pending too long, taking action!");
                strat.buy_order_status = OrderStatus::NoOrder;
            }
        }
    }



    let buy_price_changed = (strat.theo_bid - strat.buy_order_p).abs() / strat.theo_bid > strat.retention;
    if buy_price_changed {
        if strat.buy_order_status == OrderStatus::Live {
            if let Some(order_id) = &strat.buy_order_id {
                let cancel_req = serde_json::json!({
                    "action": "privateCancelOrder",
                    "market": format!("{}-{}", strat.symbol, strat.fx),
                    "clientOrderId": order_id,
                    "operatorId": Some(30001),
                });
                ws_writer_tx.send(Message::Text(cancel_req.to_string())).unwrap();
                strat.buy_order_status = OrderStatus::PendingCancel;
                println!("[{}][{}] Sent cancel for buy order {} and id {:?}", now, strat.symbol,strat.buy_order_p, order_id);

                



            }
        } else if matches!(
            strat.buy_order_status,
            OrderStatus::NoOrder | OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::PendingCancel
        ) {
            strat.buy_order_p = (strat.theo_bid * 10f64.powi(strat.decimals as i32)).round()
                / 10f64.powi(strat.decimals as i32);

            let client_order_id_buy = Uuid::new_v4().to_string();
            let order = CreateOrder {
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

            let order_json = serde_json::to_string(&order)?;
            ws_writer_tx.send(Message::Text(order_json)).unwrap();

            strat.buy_order_id = Some(client_order_id_buy);
            strat.buy_order_status = OrderStatus::PendingNew;
            strat.buy_sent_at = Some(Instant::now());
            println!("[{}][{}] Sent new buy order at {} and id {:?}", now, strat.symbol, strat.buy_order_p, strat.buy_order_id);
        }
    }


   

    // ===== SELL ORDER =====
    if strat.sell_order_status == OrderStatus::PendingNew {
        if let Some(sent_at) = strat.sell_sent_at {
            if Instant::now().duration_since(sent_at) > timeout {
                println!("Sell order has been pending too long, taking action!");
                strat.sell_order_status = OrderStatus::NoOrder;
            }
        }
    }

    let sell_price_changed = (strat.theo_ask - strat.sell_order_p).abs() / strat.theo_ask > strat.retention;
    if sell_price_changed {
        if strat.sell_order_status == OrderStatus::Live {
            if let Some(order_id) = &strat.sell_order_id {
                let cancel_req = serde_json::json!({
                    "action": "privateCancelOrder",
                    "market": format!("{}-{}", strat.symbol, strat.fx),
                    "clientOrderId": order_id,
                    "operatorId": Some(30001),
                });
                ws_writer_tx.send(Message::Text(cancel_req.to_string())).unwrap();
                strat.sell_order_status = OrderStatus::PendingCancel;
                println!("[{}][{}] Sent cancel for sell order {},order id {:?}", now, strat.symbol, strat.sell_order_p,  strat.sell_order_id);
            } 
        } else if matches!(
            strat.sell_order_status,
            OrderStatus::NoOrder | OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::PendingCancel
        ) {
            strat.sell_order_p = (strat.theo_ask * 10f64.powi(strat.decimals as i32)).round()
                / 10f64.powi(strat.decimals as i32);

            let client_order_id_sell = Uuid::new_v4().to_string();
            let order = CreateOrder {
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

            let order_json = serde_json::to_string(&order)?;
            ws_writer_tx.send(Message::Text(order_json)).unwrap();

            strat.sell_order_id = Some(client_order_id_sell);
            strat.sell_order_status = OrderStatus::PendingNew;
            strat.sell_sent_at = Some(Instant::now());

            println!("[{}][{}] Sent new sell order at {}, and orderid{:?}", now, strat.symbol, strat.sell_order_p, strat.sell_order_id);
        }
    }

    Ok(strat)
}


