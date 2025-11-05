use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{info, error};
use uuid::Uuid;
use atomic_float::AtomicF64;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::{AtomicTheo, AtomicPriceState, AtomicStrategy};
use crate::utils::RUNTIME;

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
    const DEBUG: bool = true;
    macro_rules! log {
        ($($arg:tt)*) => {
            if DEBUG {
                println!($($arg)*);
            }
        };
    }

    // --- 1️⃣ Market snapshot ---
    let (best_bid, bid_sz, best_ask, ask_sz, _ts) = bv_state.snapshot();
    if best_bid == 0.0 || best_ask == 0.0 {
        log!("⚠️ {sym}: invalid snapshot (bid={best_bid}, ask={best_ask})");
        return;
    }

    // --- 2️⃣ Compute theo & targets ---
    let snap = strategy.strat_snapshot();
    let theo_px = snap.compute_theo(mid, pred);
    let (target_buy_px, target_sell_px) = snap.target_prices(theo_px);
    let qty = snap.size;
    let market = format!("{}-EUR", sym.to_uppercase());

    log!("▶️ {sym}: theo={theo_px:.2} mid={mid:.2} bid={best_bid:.2} ask={best_ask:.2}");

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
        matches!(
            InternalOrderStatus::from_u64(st_u64),
            New | Live | PartiallyFilled | Pending
        )
    };

    // --- 4️⃣ Core logic: update/create one order per side ---
    let update_or_create = |side: &str, target_px: f64| {
        let target_px = round_px(target_px, side);

        // 🧮 Determine join vs theo retreat behavior
        let join_px = if side == "buy" {
            if target_px >= best_ask {
                log!("🤝 {sym}:buy target crosses ask → join bid @ {best_bid:.2}");
                best_bid
            } else if best_bid > target_px {
                log!("📉 {sym}:buy best_bid({best_bid:.2}) > theo_bid({target_px:.2}) → quote theo");
                target_px
            } else {
                target_px
            }
        } else {
            if target_px <= best_bid {
                log!("🤝 {sym}:sell target crosses bid → join ask @ {best_ask:.2}");
                best_ask
            } else if best_ask < target_px {
                log!("📈 {sym}:sell best_ask({best_ask:.2}) < theo_ask({target_px:.2}) → quote theo");
                target_px
            } else {
                target_px
            }
        };

        // --- Find existing order on this side ---
        let maybe_entry = orders.orders.iter().find(|e| {
            let o = e.value();
            o.symbol.eq_ignore_ascii_case(sym)
                && o.side.eq_ignore_ascii_case(side)
                && is_active(o.status.load(Ordering::Relaxed))
        });

        match maybe_entry {
            Some(entry) => {
                let cid = entry.key().clone();
                let o = entry.value();
                let current_px = o.intent_price.load(Ordering::Relaxed);

                if (current_px - join_px).abs() >= tick_size {
                    log!("🔁 {sym}:{side} update {cid} → {join_px:.2}");
                    o.intent_price.store(join_px, Ordering::Relaxed);
                    o.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
                    o.inflight.store(true, Ordering::Relaxed);

                    if let Some(global_client) = BITVAVO_CLIENT.get() {
                        let client = global_client.clone();
                        let mkt = market.clone();
                        let cid_c = cid.clone();
                        RUNTIME.block_on(async move {
                            let mut c = client.lock().await;
                            let price_str = format!("{:.2}", join_px);
                            let qty_str = format!("{:.3}", qty);
                            if let Err(e) = c.update_order(&mkt, &cid_c, &price_str, &qty_str, true).await {
                                error!(%mkt, %cid_c, ?e, "❌ update_order failed");
                            }
                        });
                    }
                } else {
                    log!("✅ {sym}:{side} unchanged @ {current_px:.2}");
                }
            }

            None => {
                // --- Skip if another inflight order exists ---
                let inflight_exists = orders.orders.iter().any(|e| {
                    let o = e.value();
                    o.symbol.eq_ignore_ascii_case(sym)
                        && o.side.eq_ignore_ascii_case(side)
                        && o.inflight.load(Ordering::Relaxed)
                });

                if inflight_exists {
                    log!("⏳ {sym}:{side} skipping create — inflight order exists");
                    return;
                }

                // --- Safe to create ---
                let client_id = Uuid::new_v4().to_string();
                log!("🆕 {sym}:{side} create {client_id} @ {join_px:.2}");
                let info = Arc::new(OrderInfo::new(&client_id, sym, side, join_px, qty, "GTC"));
                info.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
                info.inflight.store(true, Ordering::Relaxed);
                info.intent_price.store(join_px, Ordering::Relaxed);
                orders.insert(info.clone());

                if let Some(global_client) = BITVAVO_CLIENT.get() {
                    let client = global_client.clone();
                    let mkt = market.clone();
                    let side_s = side.to_string();
                    let cid_c = client_id.clone();
                    RUNTIME.block_on(async move {
                        let mut c = client.lock().await;
                        let price_str = format!("{:.2}", join_px);
                        let qty_str = format!("{:.3}", qty);
                        if let Err(e) = c.create_order(&mkt, &side_s, &price_str, &qty_str, "GTC", &cid_c, true).await {
                            error!(%mkt, %side_s, %cid_c, ?e, "❌ create_order failed");
                        }
                    });
                }
            }
        }
    };

    // --- 5️⃣ Apply for both sides ---
    update_or_create("buy", target_buy_px);
    update_or_create("sell", target_sell_px);
}
