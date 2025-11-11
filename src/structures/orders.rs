use std::fmt;
use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::{debug, info, warn};
use serde::{Deserialize, Serialize};
use dashmap::DashMap;
use atomic_float::AtomicF64;

use crate::exchanges::bitvavo::BITVAVO_CLIENT;
use crate::utils::RUNTIME;
use crate::utils::now_micro;



// ===============
// 🔧 time helpers
// ===============
#[inline(always)]
fn now_ns() -> u64 {
    // Monotonic-ish: Instant::now() since process start; represent it as nanos
    // (Absolute wall-clock not needed for staleness; if you need UTC, store both.)
    Instant::now()
        .duration_since(Instant::now() - Duration::from_nanos(1)) // 1ns trick to get a non-zero base
        .as_nanos() as u64
}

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
                Lost => "Lost",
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
            InternalOrderStatus::Lost             => "LOST",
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
    pub inflight: bool,
    pub status: String,
    pub order_type: String,
    pub intent_price: f64,
    pub last_update_time: u64,
    pub last_confirm_time: u64,
    pub last_seen_ns: u64,
}

#[derive(Debug)]
pub struct OrderInfo {
    pub id: String,
    pub client_order_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,

    pub price: AtomicF64,
    pub qty: AtomicF64,
    pub filled_qty: AtomicF64,
    pub inflight: AtomicBool,
    pub intent_price: AtomicF64,
    pub status: AtomicU64,

    // ⏱ lock-free timestamps (nanos)
    pub last_update_time: AtomicU64,
    pub last_confirm_time: AtomicU64,
    pub last_seen_ns: AtomicU64,
}

impl OrderInfo {
    pub fn new(client_order_id: &str, symbol: &str, side: &str, price: f64, qty: f64, order_type: &str) -> Self {
        let now = now_micro();
        Self {
            id: String::new(),
            client_order_id: client_order_id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            order_type: order_type.to_string(),

            price: AtomicF64::new(price),
            qty: AtomicF64::new(qty),
            filled_qty: AtomicF64::new(0.0),
            inflight: AtomicBool::new(false),
            intent_price: AtomicF64::new(price),
            status: AtomicU64::new(InternalOrderStatus::Pending as u64),

            last_update_time: AtomicU64::new(now),
            last_confirm_time: AtomicU64::new(now),
            last_seen_ns: AtomicU64::new(0),
        }
    }

    #[inline(always)]
    pub fn mark_inflight(&self, new_intent: f64) {
        self.intent_price.store(new_intent, Ordering::Relaxed);
        self.inflight.store(true, Ordering::Relaxed);
        debug!(symbol = %self.symbol, side = %self.side, intent_price = new_intent, "Marked inflight");
    }

    #[inline(always)]
    pub fn clear_inflight(&self) {
        self.inflight.store(false, Ordering::Relaxed);
        debug!(symbol = %self.symbol, side = %self.side, "Cleared inflight");
    }

    #[inline(always)]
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
        self.set_status(new_status);
    }

    #[inline(always)]
    pub fn set_status(&self, s: InternalOrderStatus) {
        self.status.store(s as u64, Ordering::Relaxed);
        let now = now_micro();
        self.last_confirm_time.store(now, Ordering::Relaxed);
        //println!("🕒 last_confirm_time = {}", self.last_confirm_time.load(Ordering::Relaxed));
    }

    
    #[inline(always)]
    pub fn update_price(&self, px: f64) {
        self.price.store(px, Ordering::Relaxed);
    }


    pub fn update_status_time(&self) {
        let now = now_ns();
        //println!("🕒 last_confirm_time = {}", self.last_confirm_time.load(Ordering::Relaxed));
        self.last_confirm_time.store(now, Ordering::Relaxed);
        }

        
    pub fn update_update_time(&self) {
        let last_status = self.last_confirm_time.load(Ordering::Relaxed);
        let last_update = self.last_update_time.load(Ordering::Relaxed);
        let now = now_micro();
    
        // Only refresh if this update happens after the last known status update
        if last_update <= last_status {
                self.last_update_time.store(now, Ordering::Relaxed);
                //println!("🕒 last_confirm_time = {}", self.last_confirm_time.load(Ordering::Relaxed));
            }
        }
    

    #[inline(always)]
    pub fn time_since_update(&self) -> Duration {
        // approximate using deltas of Instant::now() in nanos
        let now = now_micro();
        let then = self.last_update_time.load(Ordering::Relaxed);
        Duration::from_micros(now.saturating_sub(then))
    }

    #[inline(always)]
    pub fn age_since_seen(&self) -> Duration {
        let now = now_micro();
        let then = self.last_seen_ns.load(Ordering::Relaxed);
        Duration::from_nanos(now.saturating_sub(then))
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
            inflight: self.inflight.load(Ordering::Relaxed),
            status: <&'static str>::from(st).to_string(),
            order_type: self.order_type.clone(),
            intent_price: self.intent_price.load(Ordering::Relaxed),
            last_update_time: self.last_update_time.load(Ordering::Relaxed),
            last_confirm_time: self.last_confirm_time.load(Ordering::Relaxed),
            last_seen_ns: self.last_seen_ns.load(Ordering::Relaxed),
        }
    }
}

impl Default for OrderInfo {
    fn default() -> Self {
        let now = now_micro();
        Self {
            id: String::new(),
            client_order_id: String::new(),
            symbol: String::new(),
            side: String::new(),
            order_type: "LIMIT".into(),
            price: AtomicF64::new(0.0),
            qty: AtomicF64::new(0.0),
            filled_qty: AtomicF64::new(0.0),
            inflight: AtomicBool::new(false),
            intent_price: AtomicF64::new(0.0),
            status: AtomicU64::new(InternalOrderStatus::Pending as u64),
            last_update_time: AtomicU64::new(now),
            last_confirm_time: AtomicU64::new(now),
            last_seen_ns: AtomicU64::new(now),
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

    pub fn iter(&self) -> dashmap::iter::Iter<'_, String, Arc<OrderInfo>> {
        self.orders.iter()
    }

    pub fn get(&self, key: &str) -> Option<dashmap::mapref::one::Ref<'_, String, Arc<OrderInfo>>> {
        self.orders.get(key)
    }

    pub fn remove(&self, client_order_id: &str) {
        self.orders.remove(client_order_id);
    }

    pub fn mark_cancelled(&self, client_order_id: &str) {
        if let Some(o) = self.orders.get_mut(client_order_id) {
            o.set_status(InternalOrderStatus::Canceled);
            o.clear_inflight();
            info!(symbol = %o.symbol, cid = %client_order_id, "Marked order as CANCELLED");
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

    /// Example: kill orders that have been NEW/PENDING/LIVE for too long without any event.
    pub fn cancel_stale_actives(&self, max_age: Duration) {
        let stale: Vec<String> = self.orders.iter()
        .filter_map(|e| {
            let o = e.value();
            let st = InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed));
            let age = o.time_since_update();

            // ✅ minimal tweak: require update > confirm
            let update_ts = o.last_update_time.load(Ordering::Relaxed);
            let confirm_ts = o.last_confirm_time.load(Ordering::Relaxed);

            if matches!(st, InternalOrderStatus::Pending)
                && age >= max_age
                && update_ts > confirm_ts   // ✅ added check
            {
                Some(e.key().clone())
            } else {
                None
            }
        })
        .collect();

    for cid in stale {
        if let Some(entry) = self.orders.get(&cid) {
            let o = entry.value();
            o.set_status(InternalOrderStatus::Canceled);
            o.clear_inflight();
            println!("💀 Stale active order cancelled: {} [{} {}]", cid, o.symbol, o.side);
        }
    }
    }


    pub fn print(&self) {
        println!("------ Active Orders ------");
        for o in self.orders.iter() {

            let age_status = o.time_since_update();
            let s = o.snapshot();
            
            println!(
                "{} | {} | {} | {:.4}@{:.2} | filled={:.4}/{:.4} | status={} | inflight={} | intent={:.2} | exch_id={} | last_status_age={}ms| order sent {}| status update {}",
                s.client_order_id, s.symbol, s.side, s.qty, s.price, s.filled_qty, s.qty,
                s.status, s.inflight, s.intent_price, s.id,
                age_status.as_millis(),s.last_update_time,s.last_confirm_time,

            );


        }
        println!("---------------------------");
    }

    pub fn cleanup_stale_orders(&self, max_age_ms: u64) {
        use tokio::task;
    
        let mut stale_orders = Vec::new();
    
        // Find stale orders
        for o in self.orders.iter() {
            let age = o.time_since_update();
            if age > Duration::from_millis(max_age_ms) {
                stale_orders.push(o.client_order_id.clone());
            }
        }
    
        // Remove or mark as lost, and cancel remotely if needed
        for cid in stale_orders {
            if let Some((_, o)) = self.orders.remove(&cid) {
                let age_ms = o.time_since_update().as_millis();
                println!(
                    "💀 [{}] Removed stale order [{}] ({} ms old)",
                    chrono::Local::now().format("%H:%M:%S%.3f"),
                    cid,
                    age_ms
                );
    
                o.status.store(InternalOrderStatus::Lost as u64, Ordering::Relaxed);
    
                // Only cancel at exchange if still inflight or recently pending
                let inflight = o.inflight.load(Ordering::Relaxed);
                let st = InternalOrderStatus::from_u64(o.status.load(Ordering::Relaxed));
                let should_cancel = inflight
                    || matches!(st, InternalOrderStatus::Pending | InternalOrderStatus::Live);
    
                if should_cancel {
                    if let Some(global_client) = crate::exchanges::bitvavo::BITVAVO_CLIENT.get() {
                        let client = global_client.clone();
                        let market = o.symbol.clone();
                        let cid_clone = cid.clone();
    
                        task::spawn(async move {
                            let mut c = client.lock().await;
                            match c.cancel_order(&market, &cid_clone).await {
                                Ok(_) => println!(
                                    "🛑 [{}] Cancelled stale order {} [{}]",
                                    chrono::Local::now().format("%H:%M:%S%.3f"),
                                    cid_clone,
                                    market
                                ),
                                Err(e) => eprintln!(
                                    "❌ [{}] Failed to cancel {}: {:?}",
                                    chrono::Local::now().format("%H:%M:%S%.3f"),
                                    cid_clone,
                                    e
                                ),
                            }
                        });
                    }
                }
            }
        }
    }


}
