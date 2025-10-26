use serde::{Serialize, Deserialize};
use std::time::Instant;
use crate::structures::OrderStatus;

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
    pub start_position: f64,
    pub desired_position: f64,
    pub current_position: f64,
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
            min_position: -2.0,
            max_position: 2.0,
            size: 0.002,
            bid_offset: 0.000175,
            sell_offset: 0.000175,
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
            start_position : 0.0,
            desired_position: 0.04,
            current_position: 0.0,
            pos_skew: 0.0,
            theo_bid: 0.0,
            theo_ask: 0.0,
            bid: 0.0,
            ask: 0.0,
        }
    }
}
