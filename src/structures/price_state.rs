use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Default, Clone)]
pub struct PriceState {
    /// (bid_px, bid_sz, ask_px, ask_sz, ts)
    pub book_buffer: VecDeque<(f64, f64, f64, f64, u64)>,
    /// (price, qty, side, ts)
    pub trade_buffer: VecDeque<(f64, f64, String, u64)>,

    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub bid_amt: Option<f64>,
    pub ask_amt: Option<f64>,
}

impl PriceState {
    /// Push a new order book update (bid/ask + sizes + timestamp)
    pub fn push_book(&mut self, bid_px: f64, bid_sz: f64, ask_px: f64, ask_sz: f64, ts: u64) -> bool {
        let changed = match self.book_buffer.back() {
            Some(&(prev_bid, _, prev_ask, _, _)) => prev_bid != bid_px || prev_ask != ask_px,
            None => true,
        };

        if self.book_buffer.len() >= 1 {
            self.book_buffer.pop_front();
        }

        self.book_buffer.push_back((bid_px, bid_sz, ask_px, ask_sz, ts));
        self.bid = Some(bid_px);
        self.ask = Some(ask_px);
        self.bid_amt = Some(bid_sz);
        self.ask_amt = Some(ask_sz);

        changed
    }

    /// Push a new trade (price, qty, side, ts)
    pub fn push_trade(&mut self, price: f64, qty: f64, side: String, ts: u64) {
        if self.trade_buffer.len() >= 1 {
            self.trade_buffer.pop_front();
        }
        self.trade_buffer.push_back((price, qty, side, ts));
    }

    /// Latest book snapshot
    pub fn last_book(&self) -> Option<&(f64, f64, f64, f64, u64)> {
        self.book_buffer.back()
    }

    /// Latest trade snapshot
    pub fn last_trade(&self) -> Option<&(f64, f64, String, u64)> {
        self.trade_buffer.back()
    }

    /// 🟢 Returns latest (bid, bid_amt, ask, ask_amt)
    pub fn best_book(&self) -> (f64, f64, f64, f64) {
        (
            self.bid.unwrap_or(0.0),
            self.bid_amt.unwrap_or(0.0),
            self.ask.unwrap_or(0.0),
            self.ask_amt.unwrap_or(0.0),
        )
    }

    /// Compute midprice = (bid + ask) / 2.0
    pub fn get_mid(&self) -> f64 {
        match (self.bid, self.ask) {
            (Some(b), Some(a)) if a > 0.0 && b > 0.0 => (a + b) / 2.0,
            _ => 0.0,
        }
    }

    /// Returns the spread = ask - bid (or 0.0 if missing)
    pub fn get_spread(&self) -> f64 {
        match (self.bid, self.ask) {
            (Some(b), Some(a)) if a > b => a - b,
            _ => 0.0,
        }
    }

    /// ✅ Valid if both bid and ask exist
    pub fn is_valid(&self) -> bool {
        self.bid.is_some() && self.ask.is_some()
    }

    /// Async mid fetch from state
    pub async fn get_binance_mid(
        state: Arc<Mutex<HashMap<String, PriceState>>>,
        sym: &str,
    ) -> f64 {
        let map = state.lock().await;
        map.get(&format!("{}", sym))
            .map(|ps| ps.get_mid())
            .unwrap_or(0.0)
    }
}
