use std::sync::Arc;
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::exchanges::bitvavo::client::BITVAVO_CLIENT;
use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::{AtomicTheo, AtomicPriceState, AtomicStrategy};
use crate::utils::RUNTIME;

const VERBOSE_LOGGING: bool = false;

pub fn quote_strategy(
    market: &str,
    mid: f64,
    pred: f64,
    bv_state: Arc<AtomicPriceState>,
    orders: Arc<OrderBook>,
    _theo: Arc<AtomicTheo>,
    strategy: Arc<AtomicStrategy>,
    tick_size: f64,
) {
    // --- 1️⃣ Market snapshot ---
    let (bid_px, _, ask_px, _, _) = bv_state.snapshot();
    if bid_px == 0.0 || ask_px == 0.0 {
        if VERBOSE_LOGGING {
            println!("⚠️ [{}] Skipping quote_strategy — invalid market snapshot", market);
        }
        return;
    }

    if mid > 1_000_000.0 {
        if VERBOSE_LOGGING {
            println!("⚠️ [{}] Skipping quote_strategy — invalid mid ({:.2})", market, mid);
        }
        return;
    }

    // --- 2️⃣ Strategy snapshot ---
    let snap = strategy.strat_snapshot();
    let theo_px = snap.compute_theo(mid, pred);
    let (target_buy_px, target_sell_px) = snap.target_prices(theo_px);
    let qty = snap.size;
    let retention = snap.retention;
    let bid_offset = snap.bid_offset;
    let sell_offset = snap.sell_offset;

    let round_px = |px: f64, side: &str| -> f64 {
        if side.eq_ignore_ascii_case("buy") {
            (px / tick_size).floor() * tick_size
        } else {
            (px / tick_size).ceil() * tick_size
        }
    };

    let is_active = |st: u64| {
        use InternalOrderStatus::*;
        matches!(
            InternalOrderStatus::from_u64(st),
            New | Live | PartiallyFilled | Pending
        )
    };

    let active_orders_on_side = |side: &str| -> Vec<(String, f64)> {
        orders
            .orders
            .iter()
            .filter_map(|e| {
                let o = e.value();
                if o.side.eq_ignore_ascii_case(side)
                    && o.symbol.eq_ignore_ascii_case(market)
                    && (is_active(o.status.load(Ordering::Relaxed)) || o.inflight.load(Ordering::Relaxed))
                {
                    Some((e.key().clone(), o.intent_price.load(Ordering::Relaxed)))
                } else {
                    None
                }
            })
            .collect()
    };

    // --- 3️⃣ Process each side ---
    for side in ["buy", "sell"] {
        let target_px = if side == "buy" { target_buy_px } else { target_sell_px };
        let new_px = round_px(target_px, side);
        let actives = active_orders_on_side(side);

        // --- Case 1: Update existing order ---
        if let Some((cid, px)) = actives.first() {
            let (lower, upper) = if side == "buy" {
                (
                    px * (1.0 - ( retention)),
                    px * (1.0 + ( retention)),
                )
            } else {
                (
                    px * (1.0 - (retention)),
                    px * (1.0 + (retention)),
                )
            };

            //if VERBOSE_LOGGING {
            //    println!(
            //        "🔎 [{}] Existing {} order {} @ {:.5} | band=[{:.5}, {:.5}] | new_px={:.5} | Δ={:.5}",
            //        market,
            //        side,
            //        cid,
            //        px,
            //        lower,
            //        upper,
            //        new_px,
            //        (new_px - *px)
            //    );
            // }

            if new_px < lower || new_px > upper {
                if VERBOSE_LOGGING {
                    println!("🔁 [{}] Updating {} order {} → {:.2}", market, side, cid, new_px);
                }

                if let Some(entry) = orders.orders.get(cid) {
                    let o = entry.value();
                    o.intent_price.store(new_px, Ordering::Relaxed);
                    o.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
                    o.inflight.store(true, Ordering::Relaxed);
                    o.update_update_time(); // ✅ only bump if behind status update
                }

                if let Some(global_client) = BITVAVO_CLIENT.get() {
                    let client = global_client.clone();
                    let cid_clone = cid.clone();
                    let p_str = format!("{:.2}", new_px);
                    let q_str = format!("{:.3}", qty);
                    RUNTIME.block_on(async move {
                        let mut c = client.lock().await;
                        let _ = c.update_order(market, &cid_clone, &p_str, &q_str, false).await;
                    });
                }
            } else if VERBOSE_LOGGING {
                println!("✅ [{}] {} order within band: {:.2}", market, side, new_px);
            }

            continue;
        }

        // --- Case 2: No active order → create new one ---
        if side_busy(&orders, market, side) {
            if VERBOSE_LOGGING {
                println!("⏸ [{}] Skipping new {} order — inflight order already present", market, side);
            }
            continue;
        }

        orders.print();

        let client_id = Uuid::new_v4().to_string();
        let info = Arc::new(OrderInfo::new(&client_id, market, side, new_px, qty, "GTC"));
        info.status.store(InternalOrderStatus::Pending as u64, Ordering::Relaxed);
        info.inflight.store(true, Ordering::Relaxed);
        info.intent_price.store(new_px, Ordering::Relaxed);
        info.update_update_time(); // ✅ mark as just updated
        orders.insert(info.clone());

        if VERBOSE_LOGGING {
            println!("🆕 [{}] Creating new {} order {} @ {:.2}", market, side, client_id, new_px);
        }

        if let Some(global_client) = BITVAVO_CLIENT.get() {
            let client = global_client.clone();
            let side_s = side.to_string();
            let cid_clone = client_id.clone();
            let p_str = format!("{:.2}", new_px);
            let q_str = format!("{:.3}", qty);
            RUNTIME.block_on(async move {
                let mut c = client.lock().await;
                let _ = c.create_order(market, &side_s, &p_str, &q_str, "GTC", &cid_clone, false).await;
            });
        }
    }
}

/// ✅ Helper: check if a side already has active/inflight orders
fn side_busy(orders: &OrderBook, market: &str, side: &str) -> bool {
    use InternalOrderStatus::*;
    orders.orders.iter().any(|e| {
        let o = e.value();
        let st = InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed));
        let inflight = o.inflight.load(Ordering::Relaxed);

        o.symbol.eq_ignore_ascii_case(market)
            && o.side.eq_ignore_ascii_case(side)
            && (matches!(st, New | Pending | Live | PartiallyFilled | Filled) || inflight)
    })
}
