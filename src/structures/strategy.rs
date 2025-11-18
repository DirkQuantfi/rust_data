use std::sync::Arc;
use atomic_float::AtomicF64;
use std::sync::atomic::Ordering;
use crate::structures::AtomicPriceState;


/// ⚡ Minimal atomic strategy struct for HFT core logic
#[derive(Debug, Default)]
pub struct AtomicStrategy {
    pub symbol: String,
    pub fx: String,
    pub primary: String,
    pub decimals: u8,

    // --- Config / Parameters ---
    pub min_position: Arc<AtomicF64>,
    pub max_position: Arc<AtomicF64>,
    pub size: Arc<AtomicF64>,
    pub bid_offset: Arc<AtomicF64>,
    pub sell_offset: Arc<AtomicF64>,
    pub retention: Arc<AtomicF64>,
    pub skew_per_sz: Arc<AtomicF64>,

    // --- Trades / PnL ---
    pub buy_trade_count: Arc<AtomicF64>,
    pub avg_buy_price: Arc<AtomicF64>,
    pub sell_trade_count: Arc<AtomicF64>,
    pub avg_sell_price: Arc<AtomicF64>,
    pub price: Arc<AtomicF64>,
    pub pnl: Arc<AtomicF64>,

    // --- Position / Theo ---
    pub pos: Arc<AtomicF64>,
    pub desired_position: Arc<AtomicF64>,
    pub current_position: Arc<AtomicF64>,
    pub pos_skew: Arc<AtomicF64>,
    pub theo_bid: Arc<AtomicF64>,
    pub theo_ask: Arc<AtomicF64>,
    pub bid: Arc<AtomicF64>,
    pub ask: Arc<AtomicF64>,
}

impl AtomicStrategy {
    pub fn new(symbol: &str) -> Self {
        Self {
            symbol: symbol.to_string(),
            fx: "EUR".into(),
            primary: "Futures".into(),
            decimals: 2,

            min_position: Arc::new(AtomicF64::new(-2.0)),
            max_position: Arc::new(AtomicF64::new(2.0)),
            size: Arc::new(AtomicF64::new(0.0020)),

            bid_offset: Arc::new(AtomicF64::new(0.0002)),
            sell_offset: Arc::new(AtomicF64::new(0.0002)),
            retention: Arc::new(AtomicF64::new(0.00005)),
            skew_per_sz: Arc::new(AtomicF64::new(0.00001)),


            buy_trade_count: Arc::new(AtomicF64::new(0.0)),
            avg_buy_price: Arc::new(AtomicF64::new(0.0)),
            sell_trade_count: Arc::new(AtomicF64::new(0.0)),
            avg_sell_price: Arc::new(AtomicF64::new(0.0)),
            price: Arc::new(AtomicF64::new(0.0)),
            pnl: Arc::new(AtomicF64::new(0.0)),

            pos: Arc::new(AtomicF64::new(0.0)),
            desired_position: Arc::new(AtomicF64::new(0.0)),
            current_position: Arc::new(AtomicF64::new(0.0)),
            pos_skew: Arc::new(AtomicF64::new(0.0)),
            theo_bid: Arc::new(AtomicF64::new(0.0)),
            theo_ask: Arc::new(AtomicF64::new(0.0)),
            bid: Arc::new(AtomicF64::new(0.0)),
            ask: Arc::new(AtomicF64::new(0.0)),
        }
    }
   
    #[inline(always)]
    pub fn push_fill(&self, side: &str, price: f64, qty: f64) {
        let snapshot = self.snapshot();
        let pos_before = snapshot.current_position;

        match side.to_ascii_lowercase().as_str() {
            "buy" => {
                let prev_qty = snapshot.buy_trade_count;
                let new_qty = prev_qty + qty;
                let new_avg = if prev_qty > 0.0 {
                    (snapshot.avg_buy_price * prev_qty + price * qty) / new_qty
                } else {
                    price
                };
                self.avg_buy_price.store(new_avg, Ordering::Relaxed);
                self.buy_trade_count.store(new_qty, Ordering::Relaxed);

                let new_pos = pos_before + qty;
                self.current_position.store(new_pos, Ordering::Relaxed);
                self.pos.store(new_pos, Ordering::Relaxed);

                let pnl = new_pos * (price - new_avg);
                self.pnl.store(pnl, Ordering::Relaxed);
            }

            "sell" => {
                let prev_qty = snapshot.sell_trade_count;
                let new_qty = prev_qty + qty;
                let new_avg = if prev_qty > 0.0 {
                    (snapshot.avg_sell_price * prev_qty + price * qty) / new_qty
                } else {
                    price
                };
                self.avg_sell_price.store(new_avg, Ordering::Relaxed);
                self.sell_trade_count.store(new_qty, Ordering::Relaxed);

                let new_pos = pos_before - qty;
                self.current_position.store(new_pos, Ordering::Relaxed);
                self.pos.store(new_pos, Ordering::Relaxed);

                let pnl = new_pos * (price - snapshot.avg_buy_price);
                self.pnl.store(pnl, Ordering::Relaxed);
            }

            _ => {}
        }
    }

    /// ⚙️ Update current position atomically
    pub fn update_position(&self, pos: f64) {
        self.current_position.store(pos, Ordering::Relaxed);
    }

    /// 💰 Update PnL atomically
    pub fn update_pnl(&self, pnl: f64) {
        self.pnl.store(pnl, Ordering::Relaxed);
    }

    /// 🧩 Update theo price based on spot + FX mid conversion (e.g. USDT→EUR)
pub fn update_mark_price(
    &self,
    spot_state: &Arc<AtomicPriceState>,
    fx_state: &Arc<AtomicPriceState>,
    ) {
    // snapshot both price states
    let mid_spot = spot_state.mid();
    let mid_fx = fx_state.mid();
    let mid_eur = mid_spot / mid_fx;

    // store atomically
    self.price.store(mid_eur, Ordering::Relaxed);
    }

    /// 🧩 Update theo bid/ask atomically
    pub fn update_theo(&self, bid: f64, ask: f64) {
        self.theo_bid.store(bid, Ordering::Relaxed);
        self.theo_ask.store(ask, Ordering::Relaxed);
    }

    pub fn strat_snapshot(&self) -> StrategySnapshot {
        StrategySnapshot {
            pos: self.pos.load(Ordering::Relaxed),
            size: self.size.load(Ordering::Relaxed),
            skew_per_sz: self.skew_per_sz.load(Ordering::Relaxed),
            bid_offset: self.bid_offset.load(Ordering::Relaxed),
            sell_offset: self.sell_offset.load(Ordering::Relaxed),
            retention: self.retention.load(Ordering::Relaxed),
            desired_position: self.desired_position.load(Ordering::Relaxed),
        }
    }

    pub fn snapshot(&self) -> StrategySnapshotII {
        StrategySnapshotII {
            current_position: self.current_position.load(Ordering::Relaxed),
            desired_position: self.desired_position.load(Ordering::Relaxed),
            pnl: self.pnl.load(Ordering::Relaxed),
            avg_buy_price: self.avg_buy_price.load(Ordering::Relaxed),
            avg_sell_price: self.avg_sell_price.load(Ordering::Relaxed),
            buy_trade_count: self.buy_trade_count.load(Ordering::Relaxed),
            sell_trade_count: self.sell_trade_count.load(Ordering::Relaxed),
            theo_bid: self.theo_bid.load(Ordering::Relaxed),
            theo_ask: self.theo_ask.load(Ordering::Relaxed),
        }
    }

    pub fn log_trade_stats(&self) {
        use std::sync::atomic::Ordering;
    
        // --- 1️⃣ Load all relevant atomics ---
        let buys = self.buy_trade_count.load(Ordering::Relaxed);
        let sells = self.sell_trade_count.load(Ordering::Relaxed);
        let avg_buy = self.avg_buy_price.load(Ordering::Relaxed);
        let avg_sell = self.avg_sell_price.load(Ordering::Relaxed);
        let pos = self.pos.load(Ordering::Relaxed);
        let desired_pos = self.desired_position.load(Ordering::Relaxed);
        let current_price = self.price.load(Ordering::Relaxed);
    
        // --- 2️⃣ Compute PnL using your structure values ---
        let pnl = buys * (current_price - avg_buy) + sells * (avg_sell - current_price);
    
        // --- 3️⃣ Store the computed PnL atomically ---
        self.pnl.store(pnl, Ordering::Relaxed);
    
        // --- 4️⃣ Print everything, including new PnL ---
        println!(
            "📊 Trades → buys: {:.4}, avg_buy: {:.2} | sells: {:.4}, avg_sell: {:.2}, pos: {:.4}, desired_pos: {:.4}, price{:.4}, pnl: {:.4}",
            buys, avg_buy, sells, avg_sell, pos, desired_pos,current_price, pnl
        );
    }


}



#[derive(Debug, Clone, Copy, Default)]
pub struct StrategySnapshotII {
    pub current_position: f64,
    pub desired_position: f64,
    pub pnl: f64,
    pub avg_buy_price: f64,
    pub avg_sell_price: f64,
    pub buy_trade_count: f64,
    pub sell_trade_count: f64,
    pub theo_bid: f64,
    pub theo_ask: f64,
}


/// A lightweight read-only struct with the values needed for computations.
#[derive(Clone, Copy, Debug)]
pub struct StrategySnapshot {
    pub pos: f64,
    pub size: f64,
    pub skew_per_sz: f64,
    pub bid_offset: f64,
    pub sell_offset: f64,
    pub retention: f64,
    pub desired_position: f64,
}


impl StrategySnapshot {
    #[inline(always)]
    pub fn compute_theo(&self, mid: f64, pred: f64) -> f64 {
        let delta_pos = self.pos - self.desired_position;
        let skew_adj = self.skew_per_sz * delta_pos / self.size.max(1e-9);
        let theo = mid * (1.0 + pred - skew_adj);

        //println!("🎯 [] mid={:.2} pred={:.5} pos={:.4}/{:.4} skew_adj={:.6} → theo={:.2}", mid, pred, self.pos, self.desired_position, skew_adj, theo);
        
        theo
    }

    #[inline(always)]
    pub fn target_prices(&self, theo_px: f64) -> (f64, f64) {
        (
            theo_px * (1.0 - self.bid_offset),
            theo_px * (1.0 + self.sell_offset),
        )
    }
}
