use std::sync::Arc;
use std::time::SystemTime;
use parking_lot::RwLock;

use crate::structures::TheoMap;

#[derive(Debug, Default)]
pub struct Theo {
    pub fair_value: Arc<RwLock<f64>>,
    pub mid_price: Arc<RwLock<f64>>,
    pub prediction: Arc<RwLock<f64>>,
    pub timestamp: Arc<RwLock<u64>>,
}

impl Theo {
    /// Create a new Theo instance with all zeros
    pub fn new() -> Self {
        Self {
            fair_value: Arc::new(RwLock::new(0.0)),
            mid_price: Arc::new(RwLock::new(0.0)),
            prediction: Arc::new(RwLock::new(0.0)),
            timestamp: Arc::new(RwLock::new(0)),
        }
    }

    /// Update the theoretical values atomically (thread-safe via RwLock)
    #[inline(always)]
    pub fn update(&self, fair: f64, mid: f64, prediction: f64) {
        *self.fair_value.write() = fair;
        *self.mid_price.write() = mid;
        *self.prediction.write() = prediction;

        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        *self.timestamp.write() = now;
    }

    /// Return a snapshot of all current Theo values
    #[inline(always)]
    pub fn snapshot(&self) -> (f64, f64, f64, u64) {
        (
            *self.fair_value.read(),
            *self.mid_price.read(),
            *self.prediction.read(),
            *self.timestamp.read(),
        )
    }
}


/// 📊 Print all Theo values from the global TheoMap
/// - Shows prediction in **basis points (bps)** = prediction * 10,000
pub fn print_theos(theo_map: &TheoMap) {
    println!("\n📊 ===== Current Theo Values =====");
    if theo_map.is_empty() {
        println!("(no symbols being tracked yet)");
        println!("=================================\n");
        return;
    }

    for entry in theo_map.iter() {
        let sym = entry.key();
        let theo: &Arc<Theo> = entry.value();

        // Read current Theo values (parking_lot::RwLock doesn't need unwrap())
        let fair = *theo.fair_value.read();
        let mid = *theo.mid_price.read();
        let prediction = *theo.prediction.read();
        let ts = *theo.timestamp.read();

        // Convert prediction to basis points (bps)
        let prediction_bps = prediction * 10_000.0;

        println!(
            "🔹 {:<10} | fair={:>10.4} | mid={:>10.4} | prediction={:>8.2} bps | ts={}",
            sym, fair, mid, prediction_bps, ts
        );
    }

    println!("=================================\n");
}

