use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, error, info};
use uuid::Uuid;

use crate::structures::Strategy;
use crate::structures::orders::{OrderBook, OrderInfo};
use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;

/// 🧠 Smart updater: create missing orders, or modify existing ones using clientOrderId
pub async fn update_orders(
    sym: &str,
    pred: f64,
    mid: f64,
    ts: u64,
    orders: Arc<Mutex<OrderBook>>,
    strat: Arc<Mutex<Strategy>>,
    tick_size: f64, // ✅ Tick size for price rounding
) {
    // --- 1️⃣ Snapshot strategy state ---
    let s = { strat.lock().await.clone() };
    let bid_offset = s.bid_offset;
    let sell_offset = s.sell_offset;
    let retention = s.retention;
    let sz = s.size;
    let pos = s.current_position-s.desired_position;
    let skew_adj = s.skew_per_sz * pos / sz;
    let theo = mid * (1.0 + pred - skew_adj);

    //println!(
    //    "📈 theo {:.4}, mid {:.4}, pred {:.5}, skew_adj {:.4}, pos {:.4}",
    //    theo, mid, pred, skew_adj, pos
    //);

    let target_buy_px = theo * (1.0 - bid_offset);
    let target_sell_px = theo * (1.0 + sell_offset);
    let qty = sz;

    // --- 2️⃣ Lock orderbook for inspection ---
    let mut ob = orders.lock().await;

    let active_statuses = ["NEW", "PENDING NEW", "PENDING UPDATE", "PARTIALLY FILLED"];

    let buy_count = ob
        .orders
        .values()
        .filter(|o| o.side == "buy" && active_statuses.contains(&o.status.as_str()))
        .count();
    let sell_count = ob
        .orders
        .values()
        .filter(|o| o.side == "sell" && active_statuses.contains(&o.status.as_str()))
        .count();

    // Helper: get first active order per side
    let choose_order = |ob: &OrderBook, side: &str| -> Option<(String, f64)> {
        ob.orders
            .iter()
            .find(|(_, o)| o.side == side && active_statuses.contains(&o.status.as_str()))
            .map(|(id, o)| (id.clone(), o.intent_price))
    };

    let buy_state = choose_order(&ob, "buy");
    let sell_state = choose_order(&ob, "sell");

    // --- 3️⃣ Detect missing or drifted orders ---
    let mut specs = Vec::new();

    if let Some((id, px)) = buy_state {
        let lower = theo * (1.0 - (bid_offset + retention));
        let upper = theo * (1.0 - (bid_offset - retention));
        if px < lower || px > upper {
            specs.push(("buy", target_buy_px, Some(id)));
        }
    } else if buy_count == 0 {
        specs.push(("buy", target_buy_px, None));
    }

    if let Some((id, px)) = sell_state {
        let lower = theo * (1.0 + (sell_offset - retention));
        let upper = theo * (1.0 + (sell_offset + retention));
        if px < lower || px > upper {
            specs.push(("sell", target_sell_px, Some(id)));
        }
    } else if sell_count == 0 {
        specs.push(("sell", target_sell_px, None));
    }

    if specs.is_empty() {
        debug!(%sym, "All orders within tolerance → skipping update");
        return;
    }

    // --- 4️⃣ Process updates and creations ---
    for (side, new_px, existing_id_opt) in specs {
        // ✅ Round to proper tick size
        let rounded_px = if side == "buy" {
            (new_px / tick_size).floor() * tick_size
        } else {
            (new_px / tick_size).ceil() * tick_size
        };

        let price_str = format!("{:.2}", rounded_px);
        let qty_str = format!("{:.3}", qty);
        let market = format!("{}-EUR", sym.to_uppercase());

        // --- 4a️⃣ Modify existing order via clientOrderId ---
        if let Some(client_order_id) = existing_id_opt {
            if let Some(order) = ob.orders.get_mut(&client_order_id) {
                order.intent_price = rounded_px;
                order.status = "PENDING UPDATE".into();
                order.inflight = true;
            }

            //println!("✏️  [{}] Updating {} → {:.2}", sym, client_order_id, rounded_px);

            if let Some(global_client) = BITVAVO_CLIENT.get() {
                let client = global_client.clone();
                let market_s = market.clone();
                let client_order_id_clone = client_order_id.clone();
                let price_str = price_str.clone();
                let qty_str = qty_str.clone();

                tokio::spawn(async move {
                    let mut c = client.lock().await;

                    // ✅ Use clientOrderId instead of orderId
                    if let Err(e) = c
                        .update_order(
                            &market_s,
                            Some(&client_order_id_clone), // clientOrderId
                            Some(&price_str),
                            Some(&qty_str),
                            Some("GTC"),
                        )
                        .await
                    {
                        error!(
                            %market_s,
                            %client_order_id_clone,
                            ?e,
                            "❌ Bitvavo privateUpdateOrder failed (clientOrderId)"
                        );
                    } else {
                        info!(
                            %market_s,
                            %client_order_id_clone,
                            "✅ Bitvavo order updated via clientOrderId"
                        );
                    }
                });
            }

            continue;
        }

        // --- 4b️⃣ Prevent over-creation ---
        if (side == "buy" && buy_count >= 1) || (side == "sell" && sell_count >= 1) {
            println!("{}{}Skipping new order creation: max per side reached",sym, side);
            continue;
        }

        // --- 4c️⃣ Create new order ---
        let client_id = Uuid::new_v4().to_string();

        let mut info = OrderInfo::new(&client_id, sym, side, rounded_px, qty, "GTC");
        info.status = "PENDING NEW".into();
        info.inflight = true;
        info.intent_price = rounded_px;
        ob.insert(client_id.clone(), info);

        println!("🆕 [{}] Creating new order {} @ {:.2} ({})", sym, client_id, rounded_px, side);

        if let Some(global_client) = BITVAVO_CLIENT.get() {
            let client = global_client.clone();
            let sym_s = market.clone();
            let side_s = side.to_string();
            let client_id_clone = client_id.clone();
            let price_str = price_str.clone();
            let qty_str = qty_str.clone();

            tokio::spawn(async move {
                let mut c = client.lock().await;

                if let Err(e) = c
                    .create_order(&sym_s, &side_s, &price_str, &qty_str, "GTC", &client_id_clone)
                    .await
                {
                    error!(
                        %sym_s, %side_s, %client_id_clone, ?e,
                        "❌ Bitvavo create_order failed"
                    );
                } else {
                    info!(
                        %sym_s, %side_s, %client_id_clone,
                        "✅ Bitvavo order created successfully"
                    );
                }
            });
        }
    }
}
