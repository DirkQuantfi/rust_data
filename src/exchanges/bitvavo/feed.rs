use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::structures::orders::{OrderBook, OrderInfo, InternalOrderStatus};
use crate::structures::AtomicStrategy;

const LOG_STATUS_CHANGES: bool = false;

/// 🧠 Main Bitvavo WebSocket message router
pub fn handle_bitvavo_message(
    value: Value,
    strat: &Arc<AtomicStrategy>,
    orders: &Arc<OrderBook>,
) {
    // 🔐 1️⃣ Handle Bitvavo WS "event" field first
    if let Some(event) = value.get("event").and_then(|v| v.as_str()) {
        match event {
            "order" => update_order_status(value, strat, orders),
            "fill"  => handle_fill_event(value, strat, orders),
            _ => {}
        }
        return;
    }

    // 🧭 2️⃣ Handle legacy Bitvavo private actions
    if let Some(action) = value.get("action").and_then(|v| v.as_str()) {
        match action {
            "privateCreateOrder" | "privateUpdateOrder" | "privateCancelOrder" => {
                update_order_status(value, strat, orders);
            }
            _ => {}
        }
        return;
    }

    // 📦 3️⃣ Handle "response" envelopes (REST echo)
    if value.get("response").is_some() {
        update_order_status(value, strat, orders);
    }
}

/// 🧾 Unified Bitvavo order handler (atomic, sync, idempotent)
pub fn update_order_status(
    value: Value,
    strat: &Arc<AtomicStrategy>,
    orders: &Arc<OrderBook>,
) {
    // 1️⃣ Bitvavo error short-circuit
    if let Some(err_code) = value.get("errorCode").and_then(|v| v.as_i64()) {
        println!("❌ Bitvavo order error: code={} msg={:?}", err_code, value.get("errorMessage"));
        //handle_bitvavo_error(err_code, &value, orders);
        return;
    }

    // 2️⃣ Extract envelope
    let resp       = value.get("response").unwrap_or(&value);
    let action     = value.get("action").and_then(|v| v.as_str()).unwrap_or("");
    let client_id  = resp.get("clientOrderId").and_then(|v| v.as_str());
    let order_id   = resp.get("orderId").and_then(|v| v.as_str());
    let status_str = resp.get("status").and_then(|v| v.as_str());
    let side       = resp.get("side").and_then(|v| v.as_str()).unwrap_or("");
    let market     = resp.get("market").and_then(|v| v.as_str()).unwrap_or("");

    if market.is_empty() {
        println!(
            "⚠️ Cannot update/create order — missing market symbol for clientOrderId={:?}",
            client_id
        );
        return;
    }

    // 3️⃣ Map external → internal
    let parsed_status = match status_str {
        Some("new") | Some("pending") => InternalOrderStatus::New,
        Some("pendingCancel")         => InternalOrderStatus::Pending,
        Some("live")                  => InternalOrderStatus::Live,
        Some("partiallyFilled")       => InternalOrderStatus::PartiallyFilled,
        Some("filled")                => InternalOrderStatus::Filled,
        Some("canceled") | Some("cancelled") => InternalOrderStatus::Canceled,
        Some("expired")               => InternalOrderStatus::Expired,
        _ if action == "privateCancelOrder" => InternalOrderStatus::Canceled,
        _ => InternalOrderStatus::Other,
    };

    // 4️⃣ Resolve key (clientOrderId preferred; fallback to orderId)
    let mut key_cid: Option<String> = client_id.map(|s| s.to_string());
    if key_cid.is_none() {
        if let Some(oid) = order_id {
            if let Some(entry) = orders.orders.iter().find(|e| e.value().id == oid) {
                key_cid = Some(entry.key().clone());
            }
        }
    }
    let Some(cid) = key_cid else { return; };

    // 5️⃣ Ensure order exists (create only if missing)
    if !orders.orders.contains_key(&cid) {
        let main_symbol = market;

        // Check if Bitvavo market matches our active symbol
        let is_valid_market =
            market.eq_ignore_ascii_case(main_symbol) || market.starts_with(&format!("{}-", main_symbol));

        if !is_valid_market {
            println!(
                "💀 [{}] Lost order detected — market mismatch: got [{}], expected [{}]. Tagging as LOST.",
                cid, market, main_symbol
            );

            // Create a LOST order entry to track this mismatch
            let mut info = OrderInfo::new(&cid, market, side, 0.0, 0.0, "LIMIT");
            info.id = order_id.unwrap_or_default().to_string();
            info.status.store(InternalOrderStatus::Lost as u64, Ordering::Relaxed);
            info.inflight.store(false, Ordering::Relaxed);
            orders.insert(Arc::new(info));

            // Immediately cancel lost order
            cancel_lost_order(&cid, orders);
            return;
        }

        // ✅ Normal case
        let mut info = OrderInfo::new(&cid, main_symbol, side, 0.0, 0.0, "LIMIT");
        info.id = order_id.unwrap_or_default().to_string();
        info.inflight.store(true, Ordering::Relaxed);
        //orders.insert(Arc::new(info)); //for now donm't create orders automatically at least check whether it was maybe a create cancel or something else
    }

    // 6️⃣ Update fields + handle status transitions
if let Some(entry) = orders.orders.get(&cid) {
    let o = entry.value();

    // (a) Update static details
    if let Some(px_str) = resp.get("price").and_then(|v| v.as_str()) {
        if let Ok(px) = px_str.parse::<f64>() {
            o.price.store(px, Ordering::Relaxed);
            o.intent_price.store(px, Ordering::Relaxed);
        }
    }
    if let Some(qty_str) = resp.get("amount").and_then(|v| v.as_str()) {
        if let Ok(qty) = qty_str.parse::<f64>() {
            o.qty.store(qty, Ordering::Relaxed);
        }
    }

    // (b) Ensure this update truly belongs to this order
    if !o.client_order_id.eq_ignore_ascii_case(&cid) {
        println!(
            "⚠️ [{}] Ignoring update for mismatched CID (local={}, incoming={})",
            o.symbol, o.client_order_id, cid
        );
        return;
    }

    if !o.symbol.eq_ignore_ascii_case(market) {
        println!(
            "💀 [{}] Ignoring cross-symbol update for CID {} (local={}, incoming={})",
            o.symbol, cid, o.symbol, market
        );
        return;
    }

    // (c) Apply monotonic status update
    apply_status(o, parsed_status);

    if LOG_STATUS_CHANGES {
        println!(
            "🔄 [{}] {} order → {:?} (inflight={}) @ {:.2}",
            o.symbol,
            o.side,
            parsed_status,
            o.inflight.load(Ordering::Relaxed),
            o.price.load(Ordering::Relaxed)
        );
    }
}

}

/// ✅ Helper to ensure order status only moves forward
fn apply_status(o: &OrderInfo, new: InternalOrderStatus) {
    use InternalOrderStatus::*;

    let current = InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed));

    let is_terminal = |s: &InternalOrderStatus| matches!(s, Filled | Canceled | Expired | Lost);
    let should_update = match (current, new) {
        (Filled, Canceled | Expired) => false, // 🚫 never downgrade a fill
        (Canceled | Expired, Filled) => true,  // ✅ allow recovery if needed
        (cur, nxt) if cur == nxt => false,     // no change
        _ => true,
    };

    if should_update {
        //println!("{:?}",new);
        o.set_status(new);

        // 🔁 inflight flag logic
        if is_terminal(&new) {
            o.inflight.store(false, Ordering::Relaxed);
        } else if matches!(new, New | Pending | Live | PartiallyFilled) {
            o.inflight.store(true, Ordering::Relaxed);
        }
    }
}

/// 💀 Cancel orders that are marked as LOST (symbol mismatch / ghost order)
fn cancel_lost_order(cid: &str, orders: &Arc<OrderBook>) {
    if let Some(entry) = orders.orders.get(cid) {
        let o = entry.value();
        o.status.store(InternalOrderStatus::Canceled as u64, Ordering::Relaxed);
        o.inflight.store(false, Ordering::Relaxed);
        println!(
            "💀 [CANCELLED LOST] order {} for [{} {}] has been marked canceled.",
            cid, o.symbol, o.side
        );
    } else {
        println!("💀 Tried to cancel LOST order [{}], but not found in order book.", cid);
    }
}

/// 💰 Dedicated Bitvavo fill event handler (atomic, sync)
pub fn handle_fill_event(
    value: Value,
    strat: &Arc<AtomicStrategy>,
    orders: &Arc<OrderBook>,
) {
    let order_id  = value.get("orderId").and_then(|v| v.as_str());
    let client_id = value.get("clientOrderId").and_then(|v| v.as_str());
    let side      = value.get("side").and_then(|v| v.as_str()).unwrap_or("");
    let market    = value.get("market").and_then(|v| v.as_str()).unwrap_or("");
    let amount    = value.get("amount").and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
    let price     = value.get("price").and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);

    // Ignore invalid fills
    if amount <= 0.0 || price <= 0.0 { return; }

    // 🔍 Skip fill for ghost/lost market
    let main_symbol = &strat.symbol;
    if !(market.eq_ignore_ascii_case(main_symbol) || market.starts_with(&format!("{}-", main_symbol))) {
        println!("💀 Ignoring fill event for LOST market [{}] (expected [{}])", market, main_symbol);
        return;
    }

    // 🔑 Resolve clientOrderId
    let mut key_cid: Option<String> = client_id.map(|s| s.to_string());
    if key_cid.is_none() {
        if let Some(oid) = order_id {
            if let Some(entry) = orders.orders.iter().find(|e| e.value().id == oid) {
                key_cid = Some(entry.key().clone());
            }
        }
    }
    let Some(cid) = key_cid else { return; };

    // Ensure order exists in local book
    if !orders.orders.contains_key(&cid) {
        let mut info = OrderInfo::new(&cid, market, side, price, amount, "LIMIT");
        info.id = order_id.unwrap_or_default().to_string();
        orders.insert(Arc::new(info));
    }

    // 🧾 Update order + strategy state
    if let Some(order) = orders.orders.get(&cid) {
        let o = order.value();

        // Update filled amount
        let prev = o.filled_qty.load(Ordering::Relaxed);
        let new_total = prev + amount;
        o.filled_qty.store(new_total, Ordering::Relaxed);

        // Update internal PnL + strategy state
        o.update_fill(amount);
        strat.price.store(price, Ordering::Relaxed);
        strat.push_fill(side, price, amount);

        // Print fill info
        let snap = strat.snapshot();
        println!(
            "💰 [{}] {} +{:.4} @ {:.2} → pos={:.4}, pnl={:.6}",
            o.symbol,
            side,
            amount,
            price,
            snap.current_position,
            snap.pnl
        );

        // ✅ Normalize filled/partial states
        let total_qty = o.qty.load(Ordering::Relaxed);
        if new_total >= total_qty - 1e-9 {
            // fully filled
            o.status.store(InternalOrderStatus::Filled as u64, Ordering::Relaxed);
            o.inflight.store(false, Ordering::Relaxed);

        } else {
            // still open
            o.status.store(InternalOrderStatus::PartiallyFilled as u64, Ordering::Relaxed);
            o.inflight.store(true, Ordering::Relaxed);
        }
    }
}

/// 🧱 Error handling (sync)
fn handle_bitvavo_error(err_code: i64, value: &Value, orders: &Arc<OrderBook>) {
    if err_code != 240 { return; }

    if let Some(cid) = value.get("clientOrderId").and_then(|v| v.as_str()) {
        if let Some(order) = orders.orders.get(cid) {
            let o = order.value();
            o.status.store(InternalOrderStatus::Canceled as u64, Ordering::Relaxed);
            o.inflight.store(false, Ordering::Relaxed);
        }
    } else {
        for entry in orders.orders.iter() {
            let o = entry.value();
            if o.inflight.load(Ordering::Relaxed) {
                o.status.store(InternalOrderStatus::Canceled as u64, Ordering::Relaxed);
                o.inflight.store(false, Ordering::Relaxed);
            }
        }
    }
}
