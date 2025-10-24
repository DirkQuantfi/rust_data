use std::collections::HashMap;
use std::time::{Instant, Duration};
use tracing::{debug, info, warn, error};
use serde::{Deserialize, Serialize};
use std::fmt;



#[derive(Debug, Clone)]
pub struct OrderInfo {
    pub id: String,                // Exchange-generated orderId (numeric, as string)
    pub client_order_id: String,   // ✅ Your client-generated ID
    pub symbol: String,
    pub side: String,              // "BUY" or "SELL"
    pub price: f64,
    pub qty: f64,                  // total order size
    pub filled_qty: f64,           // ✅ how much is filled so far
    pub created_at: Instant,
    pub filled: bool,              // ✅ true once completely filled
    pub order_type: String,        // "LIMIT", "IOC", "POST_ONLY", etc.
    pub status: String,            // ✅ "NEW", "FILLED", "PARTIALLY_FILLED", "CANCELLED", etc.

    // 🆕 Amendment tracking
    pub inflight: bool,            // ✅ true if amend/cancel/place is in progress
    pub intent_price: f64,         // ✅ target price we *want* it to be at (latest quote intent)
}

impl Default for OrderInfo {
    fn default() -> Self {
        Self {
            id: String::new(),
            client_order_id: String::new(),
            symbol: String::new(),
            side: String::new(),
            price: 0.0,
            qty: 0.0,
            filled_qty: 0.0,
            created_at: Instant::now(),
            filled: false,
            order_type: String::new(),
            status: "NEW".to_string(),
            inflight: false,
            intent_price: 0.0,
        }
    }
}

impl OrderInfo {
    /// 🆕 Create a new order record (before exchange confirmation)
    pub fn new(
        client_order_id: &str,
        symbol: &str,
        side: &str,
        price: f64,
        qty: f64,
        order_type: &str,
    ) -> Self {
        Self {
            id: String::new(),
            client_order_id: client_order_id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            price,
            qty,
            filled_qty: 0.0,
            created_at: Instant::now(),
            filled: false,
            order_type: order_type.to_string(),
            status: "PENDING NEW".to_string(),
            inflight: false,
            intent_price: price,
        }
    }

    /// 🕒 Returns how long ago the order was created
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }

    /// ➕ Update the filled quantity and set `filled = true` if fully executed
    pub fn update_fill(&mut self, fill: f64) {
        self.filled_qty += fill;
        if self.filled_qty >= self.qty {
            self.filled_qty = self.qty;
            self.filled = true;
            self.status = "FILLED".to_string();
        } else if self.filled_qty > 0.0 {
            self.status = "PARTIALLY_FILLED".to_string();
        }
    }

    /// 🗑️ Mark the order as cancelled
    pub fn mark_cancelled(&mut self) {
        self.status = "CANCELLED".to_string();
        self.filled = false;
        self.inflight = false;
    }

    /// 🚀 Mark as inflight (pending amend/cancel/place)
    pub fn mark_inflight(&mut self, new_intent: f64) {
        self.inflight = true;
        self.intent_price = new_intent;
        debug!(
            symbol = %self.symbol,
            side = %self.side,
            intent_price = self.intent_price,
            "Marked inflight"
        );
    }

    /// ✅ Clear inflight flag (after confirmation)
    pub fn clear_inflight(&mut self) {
        self.inflight = false;
        debug!(symbol = %self.symbol, side = %self.side, "Cleared inflight");
    }

    /// 🎯 Set latest intent price (without toggling inflight)
    pub fn set_intent_price(&mut self, px: f64) {
        self.intent_price = px;
    }

    /// ✅ Returns true if this order is completely filled
    pub fn is_fully_filled(&self) -> bool {
        self.filled
    }
}

#[derive(Default, Debug, Clone)]
pub struct OrderBook {
    pub orders: HashMap<String, OrderInfo>, // key = client_order_id
}

impl OrderBook {
    /// ➕ Insert a new order (keyed by client_order_id)
    pub fn insert(&mut self, client_order_id: String, info: OrderInfo) {
        self.orders.insert(client_order_id, info);
    }

    /// ❌ Remove an order entirely
    pub fn remove(&mut self, client_order_id: &str) {
        self.orders.remove(client_order_id);
    }

    /// 🚫 Mark an order as cancelled
    pub fn mark_cancelled(&mut self, client_order_id: &str) {
        if let Some(order) = self.orders.get_mut(client_order_id) {
            order.mark_cancelled();
            info!(
                symbol = %order.symbol,
                cid = %client_order_id,
                "Marked order as CANCELLED"
            );
        }
    }

    /// 🔁 Mark inflight amendment on existing order
    pub fn set_inflight(&mut self, client_order_id: &str, new_intent: f64) {
        if let Some(order) = self.orders.get_mut(client_order_id) {
            order.mark_inflight(new_intent);
        }
    }

    /// 🧹 Remove stale IOC orders older than 1s without fills
    pub fn cleanup_stale_ioc(&mut self) {
        let before = self.orders.len();

        self.orders.retain(|_, order| {
            if order.order_type == "IOC" && !order.filled && order.age() > Duration::from_secs(1) {
                warn!(
                    cid = %order.client_order_id,
                    symbol = %order.symbol,
                    age = order.age().as_secs_f64(),
                    "Removing stale IOC order (no fill)"
                );
                false
            } else {
                true
            }
        });

        let after = self.orders.len();
        if before > after {
            debug!(removed = before - after, "Cleaned up stale IOC orders");
        }
    }

    /// 📋 Print all current orders with their status
    pub fn print(&self) {
        println!("------ Active Orders ------");
        for (cid, order) in &self.orders {
            println!(
                "{} | {} | {} | {:.4}@{:.2} | filled={:.4}/{:.4} | status={} | inflight={} | intent={:.2} | exch_id={}",
                cid,
                order.symbol,
                order.side,
                order.qty,
                order.price,
                order.filled_qty,
                order.qty,
                order.status,
                order.inflight,
                order.intent_price,
                order.id
            );
        }
        println!("---------------------------");
    }

    /// 🧽 Remove all orders that are either filled or cancelled
    pub fn cleanup_filled_and_cancelled(&mut self) {
        let before = self.orders.len();

        self.orders.retain(|_, order| {
            let keep = !(order.status.eq_ignore_ascii_case("FILLED")
                || order.status.eq_ignore_ascii_case("CANCELLED"));
            if !keep {
                debug!(
                    cid = %order.client_order_id,
                    symbol = %order.symbol,
                    status = %order.status,
                    "Removing {} order from book",
                    order.status
                );
            }
            keep
        });

        let after = self.orders.len();
        if before > after {
            info!(
                removed = before - after,
                remaining = after,
                "Cleaned up filled/cancelled orders"
            );
        }
    }


}

#[derive(Debug, Deserialize, Clone)]
pub struct AsterOrderResponse {
    pub orderId: u64,
    pub symbol: String,
    pub status: String,
    pub clientOrderId: String,
    pub price: String,
    pub avgPrice: String,
    pub origQty: String,
    pub executedQty: String,
    pub side: String,
    pub updateTime: u64,
}


#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OrderStatus {
    NoOrder,          // no order in the book
    PendingNew,       // created but not yet acknowledged
    New,              // confirmed by exchange
    Live,             // confirmed active
    PendingCancel,    // cancel sent, waiting for confirmation
    Canceled,         // confirmed canceled
    Filled,           // completely filled
    PartiallyFilled,  // partially filled
    Other,            // any other status
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderStatus::NoOrder => write!(f, "NoOrder"),
            OrderStatus::PendingNew => write!(f, "PendingNew"),
            OrderStatus::New => write!(f, "New"),
            OrderStatus::Live => write!(f, "Live"),
            OrderStatus::PendingCancel => write!(f, "PendingCancel"),
            OrderStatus::Canceled => write!(f, "Canceled"),
            OrderStatus::Filled => write!(f, "Filled"),
            OrderStatus::PartiallyFilled => write!(f, "PartiallyFilled"),
            OrderStatus::Other => write!(f, "Other"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Tick {
    pub sym: String,
    pub bid: f64,
    pub bid_sz: f64,
    pub ask: f64,
    pub ask_sz: f64,
    pub ts: u64,
}