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
            let buy_key = format!("ewm_buy_{}_fut_{}", sym, span);
            let sell_key = format!("ewm_sell_{}_fut_{}", sym, span);
            let ratio_key = format!("ewm_ratio_{}_fut_{}", sym, span);
            let vwap_key = format!("ewm_vwap_all_{}_fut_{}", sym, span);
            let vwap_dis_key = format!("vwap_minus_mid_{}_fut_{}", sym, span);
    
            self.values.entry(buy_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
            self.values.entry(sell_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
            self.values.entry(ratio_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
            self.values.entry(vwap_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
            self.values.entry(vwap_dis_key).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
        }
    
        // Book-level static features
        self.values.entry(format!("bid_amt_{}_fut", sym)).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
        self.values.entry(format!("ask_amt_{}_fut", sym)).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));

        // Book-level static features
        self.values.entry(format!("bid_amt_{}_spot", sym)).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
        self.values.entry(format!("ask_amt_{}_spot", sym)).or_insert_with(|| Arc::new(AtomicF64::new(0.0)));
    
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
   


    /// Update features on a trade; no new keys will be created
    pub fn update_after_trade_atomic(
        &self,
        sym: &str,
        spot_state: &Arc<AtomicPriceState>,
        perp_state: &Arc<AtomicPriceState>,
        spans: &[usize],
        price: f64,
        qty: f64,
        side: &str,
    ) {
        let (bid, bid_amt, ask, ask_amt, _ts) = perp_state.snapshot();
        let mid = if bid > 0.0 && ask > 0.0 { (bid + ask) / 2.0 } else { price };

        let (buy_vol, sell_vol) = if side == "buy" { (qty, 0.0) } else { (0.0, qty) };

        for &span in spans {
            let alpha = 2.0 / (span as f64 + 1.0);

            let buy_key = format!("ewm_buy_{}_fut_{}", sym, span);
            let sell_key = format!("ewm_sell_{}_fut_{}", sym, span);
            let ratio_key = format!("ewm_ratio_{}_fut_{}", sym, span);
            let vwap_key = format!("ewm_vwap_all_{}_fut_{}", sym, span);
            let vwap_dis_key = format!("vwap_minus_mid_{}_fut_{}", sym, span);

            let prev_buy = self.values.get(&buy_key).unwrap().load(Ordering::Relaxed);
            let prev_sell = self.values.get(&sell_key).unwrap().load(Ordering::Relaxed);
            let prev_vwap = self.values.get(&vwap_key).unwrap().load(Ordering::Relaxed);

            let ewm_buy = alpha * buy_vol + (1.0 - alpha) * prev_buy;
            let ewm_sell = alpha * sell_vol + (1.0 - alpha) * prev_sell;
            let ewm_ratio = ewm_buy - ewm_sell;

            let total_vol = buy_vol + sell_vol;
            let total_notional = total_vol * price;
            let prev_vol = prev_buy + prev_sell;
            let prev_notional = prev_vwap * prev_vol;

            let ewm_notional = alpha * total_notional + (1.0 - alpha) * prev_notional;
            let ewm_volume = alpha * total_vol + (1.0 - alpha) * prev_vol;
            let ewm_vwap = if ewm_volume > 0.0 { ewm_notional / ewm_volume } else { prev_vwap };
            let ewm_vwap_dislocation = ewm_vwap - mid;

            // Atomic updates only
            self.values.get(&buy_key).unwrap().store(ewm_buy, Ordering::Relaxed);
            self.values.get(&sell_key).unwrap().store(ewm_sell, Ordering::Relaxed);
            self.values.get(&ratio_key).unwrap().store(ewm_ratio, Ordering::Relaxed);
            self.values.get(&vwap_key).unwrap().store(ewm_vwap, Ordering::Relaxed);
            self.values.get(&vwap_dis_key).unwrap().store(ewm_vwap_dislocation, Ordering::Relaxed);
        }

        // Book-level atomic updates
        self.values.get(&format!("bid_amt_{}_fut", sym)).unwrap().store(bid_amt, Ordering::Relaxed);
        self.values.get(&format!("ask_amt_{}_fut", sym)).unwrap().store(ask_amt, Ordering::Relaxed);

        let (bid, bid_amt, ask, ask_amt, _ts) = spot_state.snapshot();

        // Book-level atomic updates
        self.values.get(&format!("bid_amt_{}_spot", sym)).unwrap().store(bid_amt, Ordering::Relaxed);
        self.values.get(&format!("ask_amt_{}_spot", sym)).unwrap().store(ask_amt, Ordering::Relaxed);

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
