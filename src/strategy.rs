use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, error};
use crate::structures::Strategy;
use crate::exchanges::asterdex::rest::AsterRest;
use crate::structures::orders::{OrderBook, OrderInfo};

/// 🔁 Update Orders with inflight-safe amend logic (using GTC)
pub async fn update_orders(
    sym: &str,
    scaled_pred: f64,
    mid: f64,
    ts: u64,
    orders: Arc<Mutex<OrderBook>>,
    rest_client: Arc<AsterRest>,
    strat: Arc<Mutex<Strategy>>,
) {
    // --- 1️⃣ Snapshot strategy ---
    let s = { strat.lock().await.clone() };
    let bid_offset = s.bid_offset;
    let sell_offset = s.sell_offset;
    let retention = s.retention;
    let skew_per_sz = s.skew_per_sz;
    let sz = s.size;
    let pos = s.current_position;
    let _max_pos = s.max_position;
    let skew_adj = skew_per_sz * pos / sz;
    let theo = mid * (1.0 + scaled_pred - skew_adj);

    println!(
        "📈 theo {:.4}, mid {:.4}, pred {:.5} skew_adj {:.4}, pos {:.4}  ",
        theo, mid,scaled_pred, skew_adj, pos
    );

    let target_buy_px = theo * (1.0 - bid_offset);
    let target_sell_px = theo * (1.0 + sell_offset);
    let qty = sz;

    debug!(
        %sym, theo, pos, scaled_pred,
        target_buy_px, target_sell_px,
        "theo + target levels computed"
    );

    // Helper to choose the "canonical" order price per side:
    // Prefer an existing PENDING NEW (the replacement), else a NEW/WORKING, else None.
    let choose_canonical_px = |ob: &OrderBook, side: &str| -> Option<f64> {
        // Prefer PENDING NEW
        if let Some(px) = ob.orders.values()
            .filter(|o| o.side == side && o.status == "PENDING NEW")
            .map(|o| o.intent_price)
            .next()
        {
            return Some(px);
        }
        // Else a live NEW (or anything not cancelled/filled/pending-cancel)
        ob.orders.values()
            .filter(|o| o.side == side && o.status != "CANCELLED" && o.status != "FILLED" && o.status != "PENDING CANCEL")
            .map(|o| o.intent_price)
            .next()
    };

    // --- 2️⃣ Determine current state (using canonical chooser) ---
    let mut ob = orders.lock().await;
    let current_buy_px = choose_canonical_px(&ob, "BUY");
    let current_sell_px = choose_canonical_px(&ob, "SELL");

    // --- 3️⃣ Determine which sides need update ---
    let mut need_new_buy = false;
    let mut need_new_sell = false;

    if let Some(px) = current_buy_px {
        if px > theo * (1.0 - (bid_offset - retention))
            || px < theo * (1.0 - (bid_offset + retention))
        {
            need_new_buy = true;
        }
    } else {
        need_new_buy = true;
    }

    if let Some(px) = current_sell_px {
        if px > theo * (1.0 + (sell_offset + retention))
            || px < theo * (1.0 + (sell_offset - retention))
        {
            need_new_sell = true;
        }
    } else {
        need_new_sell = true;
    }

    if !need_new_buy && !need_new_sell {
        debug!(%sym, "Quotes within tolerance → skipping");
        return;
    }

    // --- 4️⃣ Iterate sides ---
    let specs = [
        ("BUY", target_buy_px, need_new_buy),
        ("SELL", target_sell_px, need_new_sell),
    ];

    for (side, target_px, need) in specs {
        if !need {
            continue;
        }

        // Round to nearest 0.1 tick (floor for buy, ceil for sell)
        let rounded_px = if side == "BUY" {
            (target_px * 1000.0).floor() / 1000.0
        } else {
            (target_px * 1000.0).ceil() / 1000.0
        };

        
        // convert to string with exactly 3 decimals
        let rounded_px = format!("{:.3}", rounded_px);
        
        // parse back to f64 for API call (if the client requires float)
        let rounded_px: f64 = rounded_px.parse().unwrap();

        // --- 5️⃣ Short-circuit if there is already a PENDING NEW at this price ---
        if let Some((pending_id, pending)) = ob.orders.iter_mut()
            .find(|(_, o)| o.side == side && o.status == "PENDING NEW")
        {
            if (pending.intent_price - rounded_px).abs() < 1e-6 {
                debug!(%sym, %side, %pending_id, price=rounded_px, "Pending-new already at target — skip");
                continue;
            } else {
                // Update the pending replacement to new price; do NOT create another
                pending.intent_price = rounded_px;
                pending.inflight = true;
                debug!(%sym, %side, %pending_id, new_price=rounded_px, "Updated existing PENDING NEW to new target");
                continue;
            }
        }

        // --- 6️⃣ If there's a live working order (not cancelled/filled/pending-cancel), AMEND it ---
        if let Some((working_id, working)) = ob.orders.iter_mut().find(|(_, o)| {
            o.side == side && o.status != "CANCELLED" && o.status != "FILLED" && o.status != "PENDING CANCEL" && o.status != "PENDING NEW"
        }) {
            if working.inflight && (working.intent_price - rounded_px).abs() < 1e-6 {
                debug!(%sym, %side, %working_id, "Already inflight for same target — skip");
                continue;
            }

            // Mark old order as pending cancel
            working.status = "PENDING CANCEL".into();
            working.inflight = true;

            let old_id = working_id.clone();
            let client_id = format!(
                "{}{}{:08x}",
                sym.to_uppercase(),
                ts % 1_000_000,
                rand::random::<u32>()
            );

            // ✅ Insert the new replacement immediately
            let mut new_info = OrderInfo::new(&client_id, sym, side, rounded_px, qty, "GTC");
            new_info.status = "PENDING NEW".into();
            new_info.inflight = true;
            new_info.intent_price = rounded_px;
            ob.insert(client_id.clone(), new_info);

            println!(
                "💾 [{}] Inserted amended order {} (replacing {}) before REST placement",
                sym, client_id, old_id
            );

            // Spawn cancel + place in background
            let rest = rest_client.clone();
            let sym_s = sym.to_string();
            let side_s = side.to_string();
            let client_id_clone = client_id.clone();

            debug!(%sym, %side, old=%old_id, new=%client_id, price=rounded_px, "starting inflight amend");

            tokio::spawn(async move {
                if let Err(e) = rest
                    .cancel_order(&format!("{}USDT", sym_s), None, Some(&old_id))
                    .await
                {
                    error!(%sym_s, %side_s, %old_id, ?e, "Cancel failed");
                }

                if let Err(e) = rest
                    .place_order(
                        &format!("{}USDT", sym_s),
                        &side_s,
                        rounded_px,
                        qty,
                        "GTC",
                        Some(client_id_clone.as_str()),
                    )
                    .await
                {
                    error!(%sym_s, %side_s, %client_id_clone, ?e, "Order placement failed");
                }
            });

            continue;
        }

        // --- 7️⃣ Otherwise, no live order on this side → place fresh ---
        // Also guard again: if some race inserted a PENDING NEW above, skip.
        if ob.orders.values().any(|o| o.side == side && o.status == "PENDING NEW") {
            debug!(%sym, %side, "Detected PENDING NEW after scan — skip creating another");
            continue;
        }

        let client_id = format!(
            "{}{}{:08x}",
            sym.to_uppercase(),
            ts % 1_000_000,
            rand::random::<u32>()
        );

        // ✅ Insert immediately before spawning REST
        let mut info = OrderInfo::new(&client_id, sym, side, rounded_px, qty, "GTC");
        info.status = "PENDING NEW".into();
        info.inflight = true;
        info.intent_price = rounded_px;
        ob.insert(client_id.clone(), info);

        println!("💾 [{}] Inserted local order {} before REST placement", sym, client_id);

        // Spawn REST placement task
        let rest = rest_client.clone();
        let sym_s = sym.to_string();
        let side_s = side.to_string();
        let client_id_clone = client_id.clone();

        tokio::spawn(async move {
            if let Err(e) = rest
                .place_order(
                    &format!("{}USDT", sym_s),
                    &side_s,
                    rounded_px,
                    qty,
                    "GTC",
                    Some(&client_id_clone),
                )
                .await
            {
                error!(%sym_s, %side_s, %client_id_clone, ?e, "Order placement failed");
            }
        });
    }
}
