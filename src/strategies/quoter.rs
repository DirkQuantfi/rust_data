use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{debug, error, info};
use uuid::Uuid;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::{AtomicTheo, AtomicPriceState,AtomicStrategy};
use crate::utils::RUNTIME;
use atomic_float::AtomicF64;

/// 🧠 Smart updater: create missing orders or modify existing ones using clientOrderId
pub fn update_orders(
    sym: &str,
    mid: f64,
    pred: f64,
    bv_state: Arc<AtomicPriceState>, // ✅ Bitvavo market tick state
    orders: Arc<OrderBook>,          // ✅ atomic DashMap wrapper
    theo: Arc<AtomicTheo>,           // ✅ atomic theoretical state
    strategy: Arc<AtomicStrategy>,
    tick_size: f64,
) {
    // --- 1️⃣ Snapshot from Bitvavo state ---
    let (bid_px, _bid_sz, ask_px, _ask_sz, _ts) = bv_state.snapshot();
    if bid_px == 0.0 || ask_px == 0.0 {
        debug!(%sym, "⚠️ Skipping update_orders — invalid market snapshot");
        return;
    }

    // --- 2️⃣ Read theoretical parameters ---
    let snap = strategy.strat_snapshot();
    let theo_px = snap.compute_theo(mid, pred);
    let (target_buy_px, target_sell_px) = snap.target_prices(theo_px);
    let qty = snap.size;
    let retention = snap.retention;
    let bid_offset = snap.bid_offset;
    let sell_offset = snap.sell_offset;

    // --- helpers ---
    let is_active = |st_u64: u64| {
        use InternalOrderStatus::*;
        matches!(InternalOrderStatus::from(st_u64), New | Live | PartiallyFilled | Pending | Filled)
    };

    // --- 4️⃣ Count active per side ---
    let buy_count = orders.orders.iter()
        .filter(|e| {
            let o = e.value();
            o.side.eq_ignore_ascii_case("buy") && is_active(o.status.load(Ordering::Relaxed))
        })
        .count();

    let sell_count = orders.orders.iter()
        .filter(|e| {
            let o = e.value();
            o.side.eq_ignore_ascii_case("sell") && is_active(o.status.load(Ordering::Relaxed))
        })
        .count();

    // --- 5️⃣ Detect missing or drifted orders ---
    let mut specs = Vec::new();

    let choose_order = |book: &OrderBook, side: &str| -> Option<(String, f64)> {
        book.orders.iter()
            .find(|e| {
                let o = e.value();
                o.side.eq_ignore_ascii_case(side) && is_active(o.status.load(Ordering::Relaxed))
            })
            .map(|e| (e.key().clone(), e.value().intent_price.load(Ordering::Relaxed)))
    };

    let buy_state  = choose_order(&orders, "buy");
    let sell_state = choose_order(&orders, "sell");

    if let Some((id, px)) = buy_state {
        let lower = theo_px * (1.0 - (bid_offset + retention));
        let upper = theo_px * (1.0 - (bid_offset - retention));
        if px < lower || px > upper {
            specs.push(("buy", target_buy_px, Some(id)));
        }
    } else if buy_count == 0 {
        specs.push(("buy", target_buy_px, None));
    }

    if let Some((id, px)) = sell_state {
        let lower = theo_px * (1.0 + (sell_offset - retention));
        let upper = theo_px * (1.0 + (sell_offset + retention));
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

    // --- 6️⃣ Process updates and creations ---
    for (side, new_px, existing_id_opt) in specs {
        // ✅ Round to proper tick size
        let rounded_px = if side == "buy" {
            (new_px / tick_size).floor() * tick_size
        } else {
            (new_px / tick_size).ceil() * tick_size
        };

        let price_str = format!("{:.2}", rounded_px);
        let qty_str   = format!("{:.3}", qty);
        let market    = format!("{}-EUR", sym.to_uppercase());

        // --- 6a️⃣ Modify existing order via clientOrderId ---
        if let Some(client_order_id) = existing_id_opt {
            if let Some(entry) = orders.orders.get(&client_order_id) {
                let o = entry.value();

                // ✅ Prevent downgrading terminal orders
                let current_status = InternalOrderStatus::from(o.status.load(Ordering::Relaxed));
                if matches!(current_status, InternalOrderStatus::Filled | InternalOrderStatus::Canceled) {
                    debug!(
                        %sym,
                        %client_order_id,
                        ?current_status,
                        "⚠️ Skipping update — order already terminal"
                    );
                    continue;
                }

                // Normal update path
                o.intent_price.store(rounded_px, Ordering::Relaxed);
                o.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
                o.inflight.store(true, Ordering::Relaxed);
            }

            if let Some(global_client) = BITVAVO_CLIENT.get() {
                let client = global_client.clone();
                let market_s = market.clone();
                let client_order_id_clone = client_order_id.clone();
                let price_str = price_str.clone();
                let qty_str = qty_str.clone();

                RUNTIME.block_on(async move {
                    let mut c = client.lock().await;
                    match c.update_order(&market_s, &client_order_id_clone, &price_str, &qty_str, false).await {
                        Ok(_) => info!(%market_s, %client_order_id_clone, "✅ Bitvavo order updated via clientOrderId"),
                        Err(e) => error!(%market_s, %client_order_id_clone, ?e, "❌ Bitvavo privateUpdateOrder failed"),
                    }
                });
            }
            continue;
        }

        // --- 6b️⃣ Prevent over-creation ---
        if (side == "buy" && buy_count >= 1) || (side == "sell" && sell_count >= 1) {
            debug!(%sym, %side, "⛔ Skipping new order creation: max per side reached");
            continue;
        }

        // --- 6c️⃣ Create new order ---
        let client_id = Uuid::new_v4().to_string();
        let info = Arc::new(OrderInfo::new(&client_id, sym, side, rounded_px, qty, "GTC"));

        info.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
        info.inflight.store(true, Ordering::Relaxed);
        info.intent_price.store(rounded_px, Ordering::Relaxed);

        orders.insert(info.clone());

        info!(%sym, %side, %client_id, price = rounded_px, "🆕 Creating new order");

        if let Some(global_client) = BITVAVO_CLIENT.get() {
            let client = global_client.clone();
            let sym_s = market.clone();
            let side_s = side.to_string();
            let client_id_clone = client_id.clone();
            let price_str = price_str.clone();
            let qty_str = qty_str.clone();

            RUNTIME.block_on(async move {
                let mut c = client.lock().await;
                match c.create_order(&sym_s, &side_s, &price_str, &qty_str, &"GTC".to_string(), &client_id_clone, false).await {
                    Ok(_) => info!(%sym_s, %side_s, %client_id_clone, "✅ Bitvavo order created successfully"),
                    Err(e) => error!(%sym_s, %side_s, %client_id_clone, ?e, "❌ Bitvavo create_order failed"),
                }
            });
        }
    }
}

