use std::fmt;
use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::HashMap;
use tracing::{debug, info, warn};
use serde::{Deserialize, Serialize};
use dashmap::DashMap;
use atomic_float::AtomicF64;

use crate::exchanges::bitvavo::BITVAVO_CLIENT;
use crate::utils::RUNTIME;

// =========================
// 🧠 Lock-free Market Tick
// =========================
#[derive(Debug)]
pub struct TickState {
    sym: String,
    bid: AtomicF64,
    bid_sz: AtomicF64,
    ask: AtomicF64,
    ask_sz: AtomicF64,
    ts: AtomicU64,
}

impl TickState {
    pub fn new(sym: &str) -> Self {
        Self {
            sym: sym.to_string(),
            bid: AtomicF64::new(0.0),
            bid_sz: AtomicF64::new(0.0),
            ask: AtomicF64::new(0.0),
            ask_sz: AtomicF64::new(0.0),
            ts: AtomicU64::new(0),
        }
    }

    pub fn update(&self, bid: f64, bid_sz: f64, ask: f64, ask_sz: f64, ts: u64) {
        self.bid.store(bid, Ordering::Relaxed);
        self.bid_sz.store(bid_sz, Ordering::Relaxed);
        self.ask.store(ask, Ordering::Relaxed);
        self.ask_sz.store(ask_sz, Ordering::Relaxed);
        self.ts.store(ts, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> Tick {
        Tick {
            sym: self.sym.clone(),
            bid: self.bid.load(Ordering::Relaxed),
            bid_sz: self.bid_sz.load(Ordering::Relaxed),
            ask: self.ask.load(Ordering::Relaxed),
            ask_sz: self.ask_sz.load(Ordering::Relaxed),
            ts: self.ts.load(Ordering::Relaxed),
        }
    }

    pub fn print_snapshot(&self) {
        let t = self.snapshot();
        println!(
            "📊 [{}] bid {:.2} ({:.4}) / ask {:.2} ({:.4}) | ts {}",
            t.sym, t.bid, t.bid_sz, t.ask, t.ask_sz, t.ts
        );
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

// =========================
// ⚙️ Order Management
// =========================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OrderStatus {
    NoOrder,
    PendingNew,
    New,
    Live,
    PendingCancel,
    Canceled,
    Filled,
    PartiallyFilled,
    Other,
    Lost,
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use OrderStatus::*;
        write!(
            f,
            "{}",
            match self {
                NoOrder => "NoOrder",
                PendingNew => "PendingNew",
                New => "New",
                Live => "Live",
                PendingCancel => "PendingCancel",
                Canceled => "Canceled",
                Filled => "Filled",
                PartiallyFilled => "PartiallyFilled",
                Other => "Other",
                Lost => "Lost", // ✅ added
            }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InternalOrderStatus {
    New = 0,
    Pending = 1,
    Live = 2,
    PartiallyFilled = 3,
    Filled = 4,
    Canceled = 5,
    Expired = 6,
    Other = 7,
    Lost = 8,
}

impl InternalOrderStatus {
    #[inline]
    pub fn from_u64(val: u64) -> Self {
        match val {
            0 => InternalOrderStatus::New,
            1 => InternalOrderStatus::Pending,
            2 => InternalOrderStatus::Live,
            3 => InternalOrderStatus::PartiallyFilled,
            4 => InternalOrderStatus::Filled,
            5 => InternalOrderStatus::Canceled,
            6 => InternalOrderStatus::Expired,
            7 => InternalOrderStatus::Other,
            8 => InternalOrderStatus::Lost,
            _ => InternalOrderStatus::Other,
        }
    }
}

impl From<InternalOrderStatus> for &'static str {
    fn from(s: InternalOrderStatus) -> Self {
        match s {
            InternalOrderStatus::Pending          => "PENDING",
            InternalOrderStatus::New              => "NEW",
            InternalOrderStatus::Live             => "LIVE",
            InternalOrderStatus::PartiallyFilled  => "PARTIALLY_FILLED",
            InternalOrderStatus::Filled           => "FILLED",
            InternalOrderStatus::Canceled         => "CANCELLED",
            InternalOrderStatus::Expired          => "EXPIRED",
            InternalOrderStatus::Other            => "OTHER",
            InternalOrderStatus::Lost             => "LOST", // ✅ added
        }
    }
}

#[derive(Debug, Clone)]
pub struct OrderSnapshot {
    pub id: String,
    pub client_order_id: String,
    pub symbol: String,
    pub side: String,
    pub price: f64,
    pub qty: f64,
    pub filled_qty: f64,
    pub created_at: Instant,
    pub inflight: bool,
    pub status: String,
    pub order_type: String,
    pub intent_price: f64,
}

#[derive(Debug)]
pub struct OrderInfo {
    pub id: String,
    pub client_order_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub created_at: Instant,

    pub price: AtomicF64,
    pub qty: AtomicF64,
    pub filled_qty: AtomicF64,
    pub inflight: AtomicBool,
    pub intent_price: AtomicF64,
    pub status: AtomicU64,
}

impl OrderInfo {
    pub fn new(client_order_id: &str, symbol: &str, side: &str, price: f64, qty: f64, order_type: &str) -> Self {
        Self {
            id: String::new(),
            client_order_id: client_order_id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            order_type: order_type.to_string(),
            created_at: Instant::now(),
            price: AtomicF64::new(price),
            qty: AtomicF64::new(qty),
            filled_qty: AtomicF64::new(0.0),
            inflight: AtomicBool::new(false),
            intent_price: AtomicF64::new(price),
            status: AtomicU64::new(InternalOrderStatus::Pending as u64),
        }
    }

    pub fn mark_inflight(&self, new_intent: f64) {
        self.intent_price.store(new_intent, Ordering::Relaxed);
        self.inflight.store(true, Ordering::Relaxed);
        debug!(symbol = %self.symbol, side = %self.side, intent_price = new_intent, "Marked inflight");
    }

    pub fn clear_inflight(&self) {
        self.inflight.store(false, Ordering::Relaxed);
        debug!(symbol = %self.symbol, side = %self.side, "Cleared inflight");
    }

    pub fn update_fill(&self, fill: f64) {
        let new_filled = self.filled_qty.load(Ordering::Relaxed) + fill;
        let qty = self.qty.load(Ordering::Relaxed);
        self.filled_qty.store(new_filled.min(qty), Ordering::Relaxed);

        let new_status = if new_filled >= qty {
            InternalOrderStatus::Filled
        } else if new_filled > 0.0 {
            InternalOrderStatus::PartiallyFilled
        } else {
            InternalOrderStatus::New
        };
        self.status.store(new_status as u64, Ordering::Relaxed);
    }

    pub fn set_status(&self, s: InternalOrderStatus) {
        self.status.store(s as u64, Ordering::Relaxed);
    }

    pub fn update_price(&self, px: f64) {
        self.price.store(px, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> OrderSnapshot {
        let st = InternalOrderStatus::from_u64(self.status.load(Ordering::Relaxed));
        OrderSnapshot {
            id: self.id.clone(),
            client_order_id: self.client_order_id.clone(),
            symbol: self.symbol.clone(),
            side: self.side.clone(),
            price: self.price.load(Ordering::Relaxed),
            qty: self.qty.load(Ordering::Relaxed),
            filled_qty: self.filled_qty.load(Ordering::Relaxed),
            created_at: self.created_at,
            inflight: self.inflight.load(Ordering::Relaxed),
            status: <&'static str>::from(st).to_string(),
            order_type: self.order_type.clone(),
            intent_price: self.intent_price.load(Ordering::Relaxed),
        }
    }
}

impl Default for OrderInfo {
    fn default() -> Self {
        Self {
            id: String::new(),
            client_order_id: String::new(),
            symbol: String::new(),
            side: String::new(),
            order_type: "LIMIT".into(),
            created_at: std::time::Instant::now(),
            price: atomic_float::AtomicF64::new(0.0),
            qty: atomic_float::AtomicF64::new(0.0),
            filled_qty: atomic_float::AtomicF64::new(0.0),
            inflight: std::sync::atomic::AtomicBool::new(false),
            intent_price: atomic_float::AtomicF64::new(0.0),
            status: std::sync::atomic::AtomicU64::new(InternalOrderStatus::Pending as u64),
        }
    }
}

// =========================
// 📖 OrderBook
// =========================
pub struct OrderBook {
    pub orders: DashMap<String, Arc<OrderInfo>>,
}

impl OrderBook {
    pub fn new() -> Self {
        Self { orders: DashMap::new() }
    }

    pub fn insert(&self, info: Arc<OrderInfo>) {
        self.orders.insert(info.client_order_id.clone(), info);
    }

    pub fn remove(&self, client_order_id: &str) {
        self.orders.remove(client_order_id);
    }

    pub fn mark_cancelled(&self, client_order_id: &str) {
        if let Some(o) = self.orders.get_mut(client_order_id) { // ✅ removed unnecessary mut
            o.set_status(InternalOrderStatus::Canceled);
            o.clear_inflight();
            info!(symbol = %o.symbol, cid = %client_order_id, "Marked order as CANCELLED");
        }
    }

    pub fn cleanup_stale_ioc(&self) {
        let before = self.orders.len();
        let mut removed = 0usize;

        let to_remove: Vec<String> = self.orders.iter()
            .filter_map(|o| {
                if o.order_type == "IOC" {
                    let snap = o.snapshot();
                    let stale = !snap.filled_qty.gt(&0.0) && snap.created_at.elapsed() > Duration::from_secs(1);
                    if stale {
                        warn!(cid = %snap.client_order_id, symbol = %snap.symbol, "Removing stale IOC order (no fill)");
                        return Some(snap.client_order_id);
                    }
                }
                None
            })
            .collect();

        for cid in to_remove {
            if self.orders.remove(&cid).is_some() {
                removed += 1;
            }
        }

        if removed > 0 {
            debug!(removed, before, after = before - removed, "Cleaned up stale IOC orders");
        }
    }

    pub fn cleanup_filled_and_cancelled(&self) {
        let before = self.orders.len();

        let to_remove: Vec<String> = self.orders.iter()
            .filter_map(|o| {
                let st = InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed));
                match st {
                    InternalOrderStatus::Filled
                    | InternalOrderStatus::Canceled
                    | InternalOrderStatus::Expired => Some(o.client_order_id.clone()),
                    _ => None,
                }
            })
            .collect();

        for cid in to_remove {
            if let Some((_, o)) = self.orders.remove(&cid) {
                let snap = o.snapshot();
                debug!(
                    cid = %snap.client_order_id,
                    symbol = %snap.symbol,
                    status = %snap.status,
                    "🧹 Removing {} order from book (cleanup)",
                    snap.status
                );
            }
        }

        let after = self.orders.len();
        if before > after {
            info!(
                removed = before - after,
                remaining = after,
                "✅ Cleaned up filled, cancelled, or expired orders"
            );
        }
    }

    pub fn cancel_if_excessive_orders(&self) {
        const VERBOSE_LOGGING: bool = true;

        let active_orders: Vec<String> = self.orders.iter()
            .filter(|entry| {
                let o = entry.value();
                matches!(
                    InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed)),
                    InternalOrderStatus::New
                        | InternalOrderStatus::Live
                        | InternalOrderStatus::Pending
                        | InternalOrderStatus::PartiallyFilled
                )
            })
            .map(|entry| entry.key().clone())
            .collect();

        let count = active_orders.len();
        if count <= 2 {
            if VERBOSE_LOGGING {
                println!("✅ Active orders within safe limit ({})", count);
            }
            return;
        }

        if VERBOSE_LOGGING {
            println!("🚨 Too many active orders ({}) — cancelling all!", count);
        }

        if let Some(global_client) = BITVAVO_CLIENT.get() {
            let client = global_client.clone();
            let market_orders: Vec<String> = active_orders.clone();

            for cid in market_orders {
                if let Some(entry) = self.orders.get(&cid) {
                    entry.value().status.store(InternalOrderStatus::Canceled as u64, Ordering::Relaxed);
                }

                let client_clone = client.clone();
                let cid_clone = cid.clone();

                RUNTIME.block_on(async move {
                    let mut c = client_clone.lock().await;
                    match c.cancel_order("ALL", &cid_clone).await {
                        Ok(_) => {
                            if VERBOSE_LOGGING {
                                println!("🛑 Cancelled order {}", cid_clone);
                            }
                        }
                        Err(e) => {
                            if VERBOSE_LOGGING {
                                println!("❌ Failed to cancel {}: {:?}", cid_clone, e);
                            }
                        }
                    }
                });
            }
        } else if VERBOSE_LOGGING {
            println!("⚠️ BITVAVO_CLIENT not initialized — cannot cancel orders");
        }
    }

    pub fn print(&self) {
        println!("------ Active Orders ------");
        for o in self.orders.iter() {
            let s = o.snapshot();
            println!(
                "{} | {} | {} | {:.4}@{:.2} | filled={:.4}/{:.4} | status={} | inflight={} | intent={:.2} | exch_id={}",
                s.client_order_id, s.symbol, s.side, s.qty, s.price, s.filled_qty, s.qty,
                s.status, s.inflight, s.intent_price, s.id
            );
        }
        println!("---------------------------");
    }
}
