use std::collections::VecDeque;
use std::collections::HashMap;
use std::time::{Instant, Duration};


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

#[derive(Default, Clone)]
pub struct PriceState {
    pub buffer: VecDeque<(f64, f64, f64, f64, u64)>, // (bid_px, bid_sz, ask_px, ask_sz, ts)
    pub bid: Option<f64>,
    pub ask: Option<f64>,
}

impl PriceState {
    pub fn push(&mut self, bid_px: f64, bid_sz: f64, ask_px: f64, ask_sz: f64, ts: u64) -> bool {
        let changed = match self.last() {
            Some(&(prev_bid, _, prev_ask, _, _)) => prev_bid != bid_px || prev_ask != ask_px,
            None => true,
        };

        if self.buffer.len() >= 1 {
            self.buffer.pop_front();
        }
        self.buffer.push_back((bid_px, bid_sz, ask_px, ask_sz, ts));

        changed
    }

    pub fn last(&self) -> Option<&(f64, f64, f64, f64, u64)> {
        self.buffer.back()
    }

    pub fn bbo_volumes(&self) -> Option<(f64, f64)> {
        self.last().map(|tuple| (tuple.1, tuple.3))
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
            decimals: 7,
            min_position: 0.0,
            max_position: 15000.0,
            size: 1000.0,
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



use serde::Deserialize;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Deserialize)]
pub struct BinanceFutBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
    #[serde(rename = "E")] pub event_time: u64,
}

#[derive(Debug, Deserialize)]
pub struct BinanceSpotBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
}

#[derive(Debug, Deserialize)]
pub struct BitvavoTicker {
    #[serde(rename = "market")] pub market: String,
    #[serde(rename = "bid")] pub bid: String,
    #[serde(rename = "ask")] pub ask: String,
    #[serde(rename = "timestamp")] pub timestamp: u64,
    #[serde(rename = "event")] pub event: String,
}

// ------------------- Parse functions -------------------
pub fn parse_binance_fut(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let t: BinanceFutBookTicker = serde_json::from_str(text).ok()?;
    Some((
        t.symbol,
        t.bid_px.parse().ok()?,
        t.bid_sz.parse().ok()?,
        t.ask_px.parse().ok()?,
        t.ask_sz.parse().ok()?,
        t.event_time,
    ))
}

pub fn parse_binance_spot(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let t: BinanceSpotBookTicker = serde_json::from_str(text).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_millis() as u64;
    Some((t.symbol, t.bid_px.parse().ok()?, t.bid_sz.parse().ok()?, t.ask_px.parse().ok()?, t.ask_sz.parse().ok()?, now))
}

pub fn parse_bitvavo(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    if v.get("event")?.as_str()? != "book" { return None; }
    let market = v.get("market")?.as_str()?.to_string();
    let bids = v.get("bids")?.as_array()?;
    let asks = v.get("asks")?.as_array()?;
    let (bid_px, bid_sz) = if let Some(b) = bids.get(0)?.as_array() { (b[0].as_str()?.parse().ok()?, b[1].as_str()?.parse().ok()?) } else { (0.0, 0.0) };
    let (ask_px, ask_sz) = if let Some(a) = asks.get(0)?.as_array() { (a[0].as_str()?.parse().ok()?, a[1].as_str()?.parse().ok()?) } else { (0.0, 0.0) };
    let ts = v.get("timestamp")?.as_u64()? / 1_000_000;
    Some((market, bid_px, bid_sz, ask_px, ask_sz, ts))
}
