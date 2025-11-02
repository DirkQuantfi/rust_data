use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use tracing::{debug, info, error};
use uuid::Uuid;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::{AtomicTheo, AtomicPriceState, AtomicStrategy};
use crate::utils::RUNTIME;

// 🕒 Cooldown tracker per symbol
static LAST_TAKER_EXEC: once_cell::sync::Lazy<DashMap<String, Instant>> =
    once_cell::sync::Lazy::new(|| DashMap::new());

/// ⚡ Pure Theo-based IOC taker strategy — trades solely from signal & theo
pub fn taker_strategy(
    sym: &str,
    mid: f64,
    pred: f64,
    _bv_state: Arc<AtomicPriceState>, // ignored (no market feed)
    orders: Arc<OrderBook>,
    _theo: Arc<AtomicTheo>,
    strategy: Arc<AtomicStrategy>,
    tick_size: f64,
) {
    // --- 1️⃣ Cooldown (100 ms per symbol) ---
    let now = Instant::now();
    if let Some(last_exec) = LAST_TAKER_EXEC.get(sym) {
        if now.duration_since(*last_exec) < Duration::from_millis(50) {
            debug!(%sym, "⏸️ Cooldown active (<100 ms)");
            return;
        }
    }

    // --- 2️⃣ Parameters from strategy ---
    let snap = strategy.strat_snapshot();
    let theo_px = snap.compute_theo(mid, pred);
    let qty = snap.size;
    let bid_offset = snap.bid_offset;
    let sell_offset = snap.sell_offset;
    let min_signal = 0.00015; // simplified static threshold for now

    let signal_strength = pred.abs();
    if signal_strength < min_signal {
        debug!(%sym, pred, min_signal, "📉 Weak signal — skip taker order");
        return;
    }

    // --- 3️⃣ Pure-theo directional logic (no mid reference) ---
    let (side, raw_price, reason) = if pred > 0.0 {
        ("buy", theo_px * (1.0 - bid_offset), "Positive signal → Buy theo")
    } else {
        ("sell", theo_px * (1.0 + sell_offset), "Negative signal → Sell theo")
    };

    // --- 4️⃣ Round theo price to tick size ---
    let rounded_px = if side == "buy" {
        (raw_price / tick_size).floor() * tick_size
    } else {
        (raw_price / tick_size).ceil() * tick_size
    };

    let price_str = format!("{:.2}", rounded_px);
    let qty_str   = format!("{:.3}", qty);
    let market = format!("{}-EUR", sym.to_uppercase());

    info!(%sym, %side, theo = theo_px, pred, reason, price = rounded_px, "⚡ Taker trigger (pure theo)");

    // --- 5️⃣ Cancel same-side maker orders first ---
    for e in orders.orders.iter() {
        let o = e.value();
        if o.side.eq_ignore_ascii_case(side)
            && matches!(
                InternalOrderStatus::from(o.status.load(Ordering::Relaxed)),
                InternalOrderStatus::New | InternalOrderStatus::Live | InternalOrderStatus::Pending
            )
        {
            if let Some(global_client) = BITVAVO_CLIENT.get() {
                let client = global_client.clone();
                let market_clone = market.clone();
                let cid_clone = e.key().clone();

                RUNTIME.block_on(async move {
                    let mut c = client.lock().await;
                    if let Err(e) = c.cancel_order(&market_clone, &cid_clone).await {
                        error!(%market_clone, %cid_clone, ?e, "❌ Taker: cancel failed");
                    }
                });
            }
        }
    }

    // --- 6️⃣ Create IOC (Immediate-Or-Cancel) order ---
    let client_id = Uuid::new_v4().to_string();
    let info = Arc::new(OrderInfo::new(&client_id, sym, side, rounded_px, qty, "IOC"));
    info.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
    info.inflight.store(true, Ordering::Relaxed);
    info.intent_price.store(rounded_px, Ordering::Relaxed);
    orders.insert(info.clone());

    info!(%sym, %side, %client_id, price = rounded_px, qty, "⚡ Sending pure-theo IOC order");

    // --- 7️⃣ Send to Bitvavo (post_only = false) ---
    if let Some(global_client) = BITVAVO_CLIENT.get() {
        let client = global_client.clone();
        let sym_s = market.clone();
        let side_s = side.to_string();
        let client_id_clone = client_id.clone();
        let price_str = price_str.clone();
        let qty_str = qty_str.clone();

        RUNTIME.block_on(async move {
            let mut c = client.lock().await;
            match c.create_order(&sym_s, &side_s, &price_str, &qty_str, "IOC", &client_id_clone, false).await {
                Ok(_) => {
                    info!(%sym_s, %side_s, %client_id_clone, "✅ Taker: IOC theo-based order sent");
                    println!(
                        "🔥 TAKER SENT → {} | {} {:.4} @ {:.3} | pred={:.5} | theo={:.2}",
                        sym_s, side_s, qty_str, price_str, pred, theo_px
                    );
                }
                Err(e) => {
                    error!(%sym_s, %side_s, %client_id_clone, ?e, "❌ Taker: create_order failed");
                    println!(
                        "❌ TAKER ERROR → {} | {} {:.4} @ {:.2} | error={:?}",
                        sym_s, side_s, qty_str, price_str, e
                    );
                }
            }
        });
    }

    // --- 8️⃣ Update cooldown ---
    LAST_TAKER_EXEC.insert(sym.to_string(), now);
}
