use std::collections::VecDeque;
use std::collections::HashMap;
use std::time::{Instant, Duration};
use serde::{Serialize, Deserialize};
use std::time::{SystemTime, UNIX_EPOCH};



#[derive(Debug, Clone, PartialEq)]
pub enum OrderStatus {
    NoOrder,           // no order in the book
    PendingNew,            // created but not yet acknowledged
    New,           // confirmed by Bitvavo
    Live,           // confirmed by Bitvavo
    PendingCancel,  // cancel sent, waiting for confirmation
    Canceled,       // confirmed canceled
    Filled,         // completely filled
    PartiallyFilled,// partially filled
    Other   ,        // any other status
}


/// Real-time market state: best bid/ask + last trade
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
    /// Keeps only the latest BBO snapshot.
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
    /// Keeps only the latest trade.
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
}

#[derive(Debug, Clone)]
pub struct Strategy {
    pub symbol: String,
    pub fx: String,
    pub primary: String,
    pub decimals: u8,
    pub min_position: f64,
    pub max_position: f64,
    pub size: f64,
    pub bid_offset: f64,    // in bps
    pub sell_offset: f64,   // in bps
    pub retention: f64,     // in bps
    pub skew_per_sz: f64,          // in bps per max position
    pub position: f64,
    pub buy_trade_count: f64,
    pub avg_buy_price: f64,
    pub sell_trade_count: f64,
    pub avg_sell_price: f64,
    pub price: f64,
    pub pnl: f64,
    pub pos: f64,
    pub buy_orders_total: f64,
    pub sell_orders_total: f64,

    // ------------------- Buy side -------------------
    pub buy_order_q: f64,
    pub buy_order_p: f64,
    pub buy_order_id: Option<String>,        // clientOrderId
    pub buy_order_status: OrderStatus,    // status ("new", "open", "filled", "canceled")
    pub buy_sent_at: Option<Instant>,   // ⬅ added

    // ------------------- Sell side -------------------
    pub sell_order_q: f64,
    pub sell_order_p: f64,
    pub sell_order_id: Option<String>,       // clientOrderId
    pub sell_order_status: OrderStatus,   // status
    pub sell_sent_at: Option<Instant>,   // ⬅ added

    // ------------------- Theo + Market -------------------
    pub desired_position: f64,
    pub balance: f64,
    pub start_position: f64,
    pub pos_skew: f64,
    pub theo_bid: f64,
    pub theo_ask: f64,
    pub bid: f64,
    pub ask: f64,
}


impl Strategy {
    pub fn new(symbol: String) -> Self {
        Self {
            symbol,
            fx: "EUR".to_string(),
            primary: "Futures".to_string(),
            decimals: 1,
            min_position: -0.01,
            max_position: 0.01,
            size: 0.002,
            bid_offset: 0.001,
            sell_offset: 0.001,
            retention: 0.000025,
            skew_per_sz: 0.000025,
            position: 0.0,
            buy_trade_count: 0.0,
            avg_buy_price: 0.0,
            sell_trade_count: 0.0,
            avg_sell_price: 0.0,
            price: 0.0,
            pnl: 0.0,
            pos: 0.0,
            buy_orders_total: 0.0,
            sell_orders_total: 0.0,

            // buy side
            buy_order_p: 0.0,
            buy_order_q: 0.0,
            buy_order_id: None,
            buy_order_status: OrderStatus::NoOrder,
            buy_sent_at: None,  
           
            
            // sell side
            sell_order_p: 0.0,
            sell_order_q: 0.0,
            sell_order_id: None,
            sell_order_status: OrderStatus::NoOrder,
            sell_sent_at: None,  

            // theo + market
            balance : 0.0,
            desired_position: 15000.0,
            start_position: 0.0,
            pos_skew: 0.0,
            theo_bid: 0.0,
            theo_ask: 0.0,
            bid: 0.0,
            ask: 0.0,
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




