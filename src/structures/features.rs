use std::sync::Arc;
use std::sync::atomic::Ordering;
use dashmap::DashMap;
use atomic_float::AtomicF64;

use crate::structures::AtomicPriceState;

#[derive(Default)]
pub struct AtomicFeatures {
    pub values: DashMap<String, Arc<AtomicF64>>,
}

impl AtomicFeatures {

    pub fn new() -> Self {
        AtomicFeatures {
            values: DashMap::new(),
        }
    }

    pub fn initialize_features_for_symbol(&self, sym: &str, spans: &[usize]) {
        for &span in spans {
            for market_type in ["spot", "fut"] {
                let buy_key = format!("ewm_buy_{}_{}_{}", sym, market_type, span);
                let sell_key = format!("ewm_sell_{}_{}_{}", sym, market_type, span);
                let ratio_key = format!("ewm_ratio_{}_{}_{}", sym, market_type, span);
                let vwap_key = format!("ewm_vwap_all_{}_{}_{}", sym, market_type, span);
                let vwap_dis_key = format!("vwap_minus_mid_{}_{}_{}", sym, market_type, span);
                let ewm_mid_key = format!("ewm_mid_{}_{}_{}", sym, market_type, span); 
                let ret_mid_key = format!("return_ewm_mid_{}_{}_{}", sym, market_type, span); 
    
                self.values.entry(buy_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
                self.values.entry(sell_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
                self.values.entry(ratio_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
                self.values.entry(vwap_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
                self.values.entry(vwap_dis_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
                self.values.entry(ewm_mid_key).or_insert_with(|| Arc::new(AtomicF64::new(2740.0))); 
                self.values.entry(ret_mid_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0))); 
            }
        }
    
        for market_type in ["spot", "fut"] {
            self.values
                .entry(format!("bid_amt_{}_{}", sym, market_type))
                .or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
            self.values
                .entry(format!("ask_amt_{}_{}", sym, market_type))
                .or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
        }
    
        println!("✅ Initialized {} spot+fut features for {}", spans.len(), sym);
    
        // (optional) still print keys for verification
        for key in self.values.iter() {
            println!("  {} = {}", key.key(), key.value().load(Ordering::Relaxed));
        }
    }

    pub fn fill_feature_buffer(&self, feature_names: &[String], feat_buffer: &mut [f32]) {
        debug_assert_eq!(
            feat_buffer.len(),
            feature_names.len(),
            "feature buffer length mismatch"
        );

        for (i, name) in feature_names.iter().enumerate() {
            feat_buffer[i] = self
                .values
                .get(name)
                .map(|v| v.load(Ordering::Relaxed) as f32)
                .unwrap_or(0.0);
        }
    }

   
    /// Return feature values in the exact order of `feature_names`
    pub fn snapshot_ordered(&self, feature_names: &[String]) -> Vec<f32> {
            feature_names
                .iter()
                .map(|name| self.values.get(name).map(|v| v.load(Ordering::Relaxed)).unwrap_or(0.0) as f32)
                .collect()
    }

    pub fn update_after_trade_atomic(
        &self,
        sym: &str,
        spot_state: &Arc<AtomicPriceState>,
        fut_state: &Arc<AtomicPriceState>,
        spans: &[usize],
        price: f64,
        qty: f64,
        side: &str,
        source: &str, // "spot" or "fut"
    ) {
        // ── Determine which side is active ─────────────────────────────
        let (is_spot_trade, is_fut_trade) = (source == "spot", source == "fut");

        // Snapshot both sides (to maintain alignment)
        let (bid_spot, bid_sz_spot, ask_spot, ask_sz_spot, _) = spot_state.snapshot();
        let (bid_fut,  bid_sz_fut,  ask_fut,  ask_sz_fut,  _) = fut_state.snapshot();

        // Define mid prices for each
        let mid_spot = if bid_spot > 0.0 && ask_spot > 0.0 {
            (bid_spot + ask_spot) / 2.0
        } else { price };
        let mid_fut = if bid_fut > 0.0 && ask_fut > 0.0 {
            (bid_fut + ask_fut) / 2.0
        } else { price };

        // Volumes for each side
        let (buy_vol_spot, sell_vol_spot) = if is_spot_trade {
            if side == "buy" { (qty, 0.0) } else { (0.0, qty) }
        } else {
            (0.0, 0.0)
        };
        let (buy_vol_fut, sell_vol_fut) = if is_fut_trade {
            if side == "buy" { (qty, 0.0) } else { (0.0, qty) }
        } else {
            (0.0, 0.0)
        };

        // ── Update both spot + fut EWMs ────────────────────────────────
        for &span in spans {
            let alpha = 2.0 / (span as f64 + 1.0);

            for (market_type, mid, buy_vol, sell_vol) in [
                ("spot", mid_spot, buy_vol_spot, sell_vol_spot),
                ("fut",  mid_fut,  buy_vol_fut,  sell_vol_fut),
            ] {
                let prefix = format!("{}_{}", sym, market_type);

                let buy_key        = format!("ewm_buy_{}_{}", prefix, span);
                let sell_key       = format!("ewm_sell_{}_{}", prefix, span);
                let ratio_key      = format!("ewm_ratio_{}_{}", prefix, span);
                let ewm_mid_key    = format!("ewm_mid_{}_{}", prefix, span);
                let ret_mid_key    = format!("return_ewm_mid_{}_{}", prefix, span);
                let vwap_key       = format!("ewm_vwap_all_{}_{}", prefix, span);
                let vwap_dis_key   = format!("vwap_minus_mid_{}_{}", prefix, span);

                //println!(  "🔍 [{}|{}|span={}] accessing keys:\n  {}\n  {}\n  {}\n  {}\n  {}\n  {}",  sym, market_type, span,buy_key, sell_key, ratio_key, ret_mid_key, vwap_key, vwap_dis_key );

                // Load previous
                let prev_buy  = self.values.get(&buy_key).unwrap().load(Ordering::Relaxed);
                let prev_sell = self.values.get(&sell_key).unwrap().load(Ordering::Relaxed);
                let prev_vwap = self.values.get(&vwap_key).unwrap().load(Ordering::Relaxed);
                let prev_mid  = self.values.get(&ewm_mid_key).unwrap().load(Ordering::Relaxed);

                // Compute EWM updates
                let ewm_buy  = alpha * buy_vol  + (1.0 - alpha) * prev_buy;
                let ewm_sell = alpha * sell_vol + (1.0 - alpha) * prev_sell;
                let ewm_ratio = ewm_buy - ewm_sell;

                let total_vol = buy_vol + sell_vol;
                let total_notional = total_vol * price;
                let prev_vol = prev_buy + prev_sell;
                let prev_notional = prev_vwap * prev_vol;

                let ewm_notional = alpha * total_notional + (1.0 - alpha) * prev_notional;
                let ewm_volume = alpha * total_vol + (1.0 - alpha) * prev_vol;
                let ewm_vwap = if ewm_volume > 0.0 { ewm_notional / ewm_volume } else { prev_vwap };
                let ewm_mid = alpha * (mid) + (1.0 - alpha) * prev_mid;
                let ewm_vwap_dislocation = ewm_vwap - mid;

                let ret_mid = (mid-ewm_mid)/ewm_mid;

                // Atomic store
                self.values.get(&buy_key).unwrap().store(ewm_buy, Ordering::Relaxed);
                self.values.get(&sell_key).unwrap().store(ewm_sell, Ordering::Relaxed);
                self.values.get(&ratio_key).unwrap().store(ewm_ratio, Ordering::Relaxed);
                self.values.get(&vwap_key).unwrap().store(ewm_vwap, Ordering::Relaxed);
                self.values.get(&vwap_dis_key).unwrap().store(ewm_vwap_dislocation, Ordering::Relaxed);
                self.values.get(&ewm_mid_key).unwrap().store(ewm_mid, Ordering::Relaxed);
                self.values.get(&ret_mid_key).unwrap().store(ret_mid, Ordering::Relaxed);
            }
        }

        // ── Update book features atomically ────────────────────────────
        self.values
            .get(&format!("bid_amt_{}_spot", sym))
            .unwrap()
            .store(bid_sz_spot, Ordering::Relaxed);
        self.values
            .get(&format!("ask_amt_{}_spot", sym))
            .unwrap()
            .store(ask_sz_spot, Ordering::Relaxed);
        self.values
            .get(&format!("bid_amt_{}_fut", sym))
            .unwrap()
            .store(bid_sz_fut, Ordering::Relaxed);
        self.values
            .get(&format!("ask_amt_{}_fut", sym))
            .unwrap()
            .store(ask_sz_fut, Ordering::Relaxed);
    }

    /// Snapshot all feature values (for inference)
    pub fn snapshot(&self) -> DashMap<String, f64> {
        let snapshot = DashMap::new();
        for kv in self.values.iter() {
            snapshot.insert(kv.key().clone(), kv.value().load(Ordering::Relaxed));
        }
        snapshot
    }
}
