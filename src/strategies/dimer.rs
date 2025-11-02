use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{debug, info, error};
use uuid::Uuid;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::{AtomicTheo, AtomicPriceState, AtomicStrategy};
use crate::utils::RUNTIME;
use atomic_float::AtomicF64;

/// ⚡ Dimer quoting strategy — tighten/widen using theo+retention, and widen if we dominate queue
pub fn dimer_strategy(
    sym: &str,
    mid: f64,
    pred: f64,
    bv_state: Arc<AtomicPriceState>,
    orders: Arc<OrderBook>,
    _theo: Arc<AtomicTheo>,
    strategy: Arc<AtomicStrategy>,
    tick_size: f64,
) {
    // --- 1️⃣ Market snapshot (need sizes for queue dominance) ---
    let (best_bid, bid_sz, best_ask, ask_sz, _ts) = bv_state.snapshot();
    if best_bid == 0.0 || best_ask == 0.0 {
        debug!(%sym, "⚠️ Skipping dimer_strategy — invalid market snapshot");
        return;
    }

    // --- 2️⃣ Compute theo + target prices from your strategy snapshot ---
    let snap = strategy.strat_snapshot();
    let theo_px = snap.compute_theo(mid, pred);
    let (target_buy_px, target_sell_px) = snap.target_prices(theo_px);
    let qty = snap.size;
    let retention = snap.retention; // tolerance band around theo, e.g. 0.001 = 10 bps

    // Queue-dominance parameters
    let dominance_factor = 1.05;   // treat as "alone" if best-level size ≤ qty * 1.05
    let widen_ticks: i64 = 10;      // how many ticks to step away if we dominate

    // --- 3️⃣ Helpers ---
    let round_px = |px: f64, side: &str| -> f64 {
        if side.eq_ignore_ascii_case("buy") {
            (px / tick_size).floor() * tick_size
        } else {
            (px / tick_size).ceil() * tick_size
        }
    };

    let is_active = |st_u64: u64| {
        use InternalOrderStatus::*;
        matches!(InternalOrderStatus::from(st_u64), New | Live | PartiallyFilled | Pending | Filled)
    };

    let apply_widen_if_dominant = |side: &str, intended_px: f64, book_px: f64, book_sz: f64| -> f64 {
        let dominate = match side {
            "buy"  => book_sz <= qty * dominance_factor,
            "sell" => book_sz <= qty * dominance_factor,
            _ => false,
        };
        if !dominate { return intended_px; }

        // Move a few ticks away from the top level (less aggressive).
        let offset = widen_ticks as f64 * tick_size;
        let widened = match side {
            "buy"  => (book_px - offset).max(0.0),
            "sell" => book_px + offset,
            _ => intended_px,
        };
        // Choose the *less aggressive* between theo-target and widened-from-book
        match side {
            "buy"  => intended_px.min(widened),
            "sell" => intended_px.max(widened),
            _ => intended_px,
        }
    };

    let market = format!("{}-EUR", sym.to_uppercase());

    // --- 4️⃣ Process both sides ---
    for side in ["buy", "sell"] {
        let (target_px, book_px, book_sz) = match side {
            "buy"  => (target_buy_px,  best_bid, bid_sz),
            "sell" => (target_sell_px, best_ask, ask_sz),
            _ => continue,
        };

        // Base target from theo (rounded to tick)
        let mut rounded_px = round_px(target_px, side);

        // Retention band around theo (don’t be more aggressive than this band allows)
        let lower_band = theo_px * (1.0 - retention);
        let upper_band = theo_px * (1.0 + retention);

        // If we dominate the queue, widen a few ticks from top
        rounded_px = apply_widen_if_dominant(side, rounded_px, book_px, book_sz);

        let price_str = format!("{:.2}", rounded_px);
        let qty_str   = format!("{:.3}", qty);

        // --- A) Existing order handling ---
        if let Some(entry) = orders.orders.iter().find(|e| {
            let o = e.value();
            o.side.eq_ignore_ascii_case(side) && is_active(o.status.load(Ordering::Relaxed))
        }) {
            let cid = entry.key().clone();
            let o = entry.value();
            let current_px = o.intent_price.load(Ordering::Relaxed);

            // Tighten toward top if theo supports it AND we’re not crossing retention
            let should_tighten = match side {
                "buy"  => rounded_px > current_px && rounded_px >= book_px && rounded_px >= lower_band,
                "sell" => rounded_px < current_px && rounded_px <= book_px && rounded_px <= upper_band,
                _ => false,
            };

            // Widen if our current price is now outside the retention band
            let should_widen = match side {
                "buy"  => current_px > upper_band,
                "sell" => current_px < lower_band,
                _ => false,
            };

            // Or if queue dominance forced a less aggressive intended price than current
            let dominance_wants_wider = match side {
                "buy"  => rounded_px < current_px,
                "sell" => rounded_px > current_px,
                _ => false,
            };

            if !should_tighten && !should_widen && !dominance_wants_wider {
                debug!(%sym, %side, current_px, intended=%rounded_px, "⏸️ Dimer: no update (within band and not dominant)");
                continue;
            }

            // Skip terminal orders
            let st = InternalOrderStatus::from(o.status.load(Ordering::Relaxed));
            if matches!(st, InternalOrderStatus::Filled | InternalOrderStatus::Canceled) {
                continue;
            }

            // Apply update
            o.intent_price.store(rounded_px, Ordering::Relaxed);
            o.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
            o.inflight.store(true, Ordering::Relaxed);

            if let Some(global_client) = BITVAVO_CLIENT.get() {
                let client = global_client.clone();
                let market_clone = market.clone();
                let cid_clone    = cid.clone();
                let price_clone  = price_str.clone();
                let qty_clone    = qty_str.clone();

                RUNTIME.block_on(async move {
                    let mut c = client.lock().await;
                    // If you updated your client to accept post_only:
                    match c.update_order(&market_clone, &cid_clone, &price_clone, &qty_clone, true).await {
                        Ok(_) => info!(%market_clone, %cid_clone, %side, "🔁 Dimer: order updated (tighten/widen, post-only)"),
                        Err(e) => error!(%market_clone, %cid_clone, ?e, "❌ Dimer: update failed"),
                    }

                    // ⬇️ If your client still has the old signature, use this instead:
                    // match c.update_order(&market_clone, &cid_clone, &price_clone, &qty_clone).await { ... }
                });
            }
            continue;
        }

        // --- B) No active order — create near top of book (within retention)
        let near_top = match side {
            "buy"  => rounded_px >= book_px * (1.0 - retention) && rounded_px >= lower_band,
            "sell" => rounded_px <= book_px * (1.0 + retention) && rounded_px <= upper_band,
            _ => false,
        };

        if !near_top {
            debug!(%sym, %side, intended=%rounded_px, book_px, "⛔ Dimer: skip create — not near book / out of band");
            continue;
        }

        let client_id = Uuid::new_v4().to_string();
        let info = Arc::new(OrderInfo::new(&client_id, sym, side, rounded_px, qty, "GTC"));
        info.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
        info.inflight.store(true, Ordering::Relaxed);
        info.intent_price.store(rounded_px, Ordering::Relaxed);
        orders.insert(info.clone());

        info!(%sym, %side, %client_id, price = rounded_px, "🆕 Dimer: new post-only order created");

        if let Some(global_client) = BITVAVO_CLIENT.get() {
            let client = global_client.clone();
            let sym_s = market.clone();
            let side_s = side.to_string();
            let client_id_clone = client_id.clone();
            let price_str = price_str.clone();
            let qty_str = qty_str.clone();

            RUNTIME.block_on(async move {
                let mut c = client.lock().await;
                match c.create_order(&sym_s, &side_s, &price_str, &qty_str, "GTC", &client_id_clone, true).await {
                    Ok(_) => info!(%sym_s, %side_s, %client_id_clone, "✅ Dimer: post-only order created"),
                    Err(e) => error!(%sym_s, %side_s, %client_id_clone, ?e, "❌ Dimer: create_order failed"),
                }
            });
        }
    }
}
