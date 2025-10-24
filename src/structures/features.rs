use std::collections::HashMap;
use crate::structures::PriceState;


#[derive(Default, Debug, Clone)]
pub struct Features {
    pub values: HashMap<String, f64>,
}

impl Features {

    pub fn print_features(map: &HashMap<String, Features>) {
        if map.is_empty() {
            println!("❌ No feature sets found.");
            return;
        }

        println!("\n📈 ===== All Feature Sets =====");
        for (sym, feats) in map {
            println!("\n🔹 Symbol: {}", sym);
            feats.print(); // calls the instance method
        }
        println!("=================================\n");
    }



    pub fn print(&self) {  // ✅ must be pub
        if self.values.is_empty() {
            println!("❌ No features stored yet.");
            return;
        }

        println!("\n📊 ===== Feature Snapshot =====");
        for (key, val) in &self.values {
            println!("🔹 {:<30} : {:>12.6}", key, val);
        }
        println!("=================================\n");
    }

    
    /// Update exponentially weighted features based on trade + book data
    pub fn update_after_trade(
        &mut self,
        sym: &str,
        ps: &PriceState,
        spans: &[usize],
        price: f64,
        qty: f64,
        side: &str,
    ) {
        // --- 1️⃣ Get book info ---
        let (bid, bid_amt, ask, ask_amt) = ps.best_book();
        let mid = if bid > 0.0 && ask > 0.0 {
            (bid + ask) / 2.0
        } else {
            price
        };
        //println!("Book for {}: bid {:.2} ({:.2}), ask {:.2} ({:.2}), mid {:.3}", sym, bid, bid_amt, ask, ask_amt, mid);

        // --- 2️⃣ Determine buy/sell volume ---
        let (buy_vol, sell_vol) = if side == "buy" {
            (qty, 0.0)
        } else {
            (0.0, qty)
        };

        // --- 3️⃣ Update EWMs ---
        for &span in spans {
            let alpha = 2.0 / (span as f64 + 1.0);

            // Keys
            let buy_key = format!("ewm_buy_{}_{}", sym, span);
            let sell_key = format!("ewm_sell_{}_{}", sym, span);
            let ratio_key = format!("ewm_ratio_{}_{}", sym, span);
            let vwap_key = format!("ewm_vwap_all_{}_{}", sym, span);
            let vwap_dis_key = format!("vwap_min_mid_{}_{}", sym, span);

            // Previous valuesc
            let prev_buy = *self.values.get(&buy_key).unwrap_or(&0.0);
            let prev_sell = *self.values.get(&sell_key).unwrap_or(&0.0);
            let prev_vwap = *self.values.get(&vwap_key).unwrap_or(&price);

            // --- EWM buy/sell volume ---
            let ewm_buy = alpha * buy_vol + (1.0 - alpha) * prev_buy;
            let ewm_sell = alpha * sell_vol + (1.0 - alpha) * prev_sell;
            let ewm_ratio = ewm_buy - ewm_sell;

            // --- VWAP (EWM of notional / volume) ---
            let total_vol = buy_vol + sell_vol;
            let total_notional = total_vol * price;
            let prev_vol = prev_buy + prev_sell;
            let prev_notional = prev_vwap * prev_vol;

            // EWM smoothed aggregates
            let ewm_notional = alpha * total_notional + (1.0 - alpha) * prev_notional;
            let ewm_volume = alpha * total_vol + (1.0 - alpha) * prev_vol;
            let ewm_vwap = if ewm_volume > 0.0 {
                ewm_notional / ewm_volume
            } else {
                prev_vwap
            };

            let ewm_vwap_dislocation = ewm_vwap - mid;

            // --- Save features ---
            self.values.insert(buy_key, ewm_buy);
            self.values.insert(sell_key, ewm_sell);
            self.values.insert(ratio_key, ewm_ratio);
            self.values.insert(vwap_key, ewm_vwap);
            self.values.insert(vwap_dis_key, ewm_vwap_dislocation);
        }

        // --- 4️⃣ Book-based static features ---
        //self.values.insert(format!("bid_{}", sym), bid);
        //self.values.insert(format!("ask_{}", sym), ask);
        self.values.insert(format!("bid_amt_{}", sym), bid_amt);
        self.values.insert(format!("ask_amt_{}", sym), ask_amt);
        //self.values.insert(format!("mid_{}", sym), mid);
    }
}

