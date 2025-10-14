use std::collections::HashMap;
use std::time::{Instant, Duration};


#[derive(Debug, Clone)]
pub struct OrderInfo {
    pub id: String,
    pub symbol: String,
    pub side: String,
    pub price: f64,
    pub qty: f64,
    pub created_at: Instant, // 🕒 when order was sent
    pub filled: bool,        // ✅ mark true once a fill is received
    pub order_type: String,  // e.g., "IOC", "LIMIT"
}

impl OrderInfo {
    pub fn new(id: &str, symbol: &str, side: &str, price: f64, qty: f64) -> Self {
        Self {
            id: id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            price,
            qty,
            created_at: Instant::now(),
            filled: false,
            order_type: "IOC".to_string(), // default IOC
        }
    }

    /// Returns the order's age
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }
}

#[derive(Default, Debug, Clone)]
pub struct OrderBook {
    pub orders: HashMap<String, OrderInfo>,
}

impl OrderBook {
    pub fn insert(&mut self, id: String, info: OrderInfo) {
        self.orders.insert(id, info);
    }

    pub fn remove(&mut self, id: &str) {
        self.orders.remove(id);
    }

    /// 🧹 Remove stale IOC orders older than 1s without fills
    pub fn cleanup_stale_ioc(&mut self) {
        let before = self.orders.len();

        self.orders.retain(|_, order| {
            if order.order_type == "IOC" && !order.filled && order.age() > Duration::from_secs(1) {
                println!(
                    "🕒 Removing stale IOC order {} ({}) — no fill after {:.2}s",
                    order.id,
                    order.symbol,
                    order.age().as_secs_f64()
                );
                false
            } else {
                true
            }
        });

        let after = self.orders.len();
        if before > after {
            println!("🧹 Cleaned up {} stale IOC orders", before - after);
        }
    }
}
