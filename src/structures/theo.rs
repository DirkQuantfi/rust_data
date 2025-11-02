use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use atomic_float::AtomicF64;
use std::sync::atomic::{AtomicU64, Ordering};




#[derive(Debug, Default)]
pub struct AtomicTheo {
    pub fair_value: Arc<AtomicF64>,
    pub mid_price: Arc<AtomicF64>,
    pub prediction: Arc<AtomicF64>,
    pub timestamp: Arc<AtomicU64>,
    pub position: Arc<AtomicF64>,
    pub skew_per_sz: Arc<AtomicF64>,
    pub size: Arc<AtomicF64>,
}

impl AtomicTheo {
    /// Create a new Theo instance with all zeros
    pub fn new() -> Self {
        Self {
            fair_value: Arc::new(AtomicF64::new(0.0)),
            mid_price: Arc::new(AtomicF64::new(0.0)),
            prediction: Arc::new(AtomicF64::new(0.0)),
            timestamp: Arc::new(AtomicU64::new(0)),
            position: Arc::new(AtomicF64::new(0.0)),
            skew_per_sz: Arc::new(AtomicF64::new(0.0)),
            size: Arc::new(AtomicF64::new(0.0)),
        }
    }

    
    /// Atomically update key theoretical values
    #[inline(always)]
    pub fn update(&self, fair: f64, mid: f64, prediction: f64) {
        self.fair_value.store(fair, Ordering::Relaxed);
        self.mid_price.store(mid, Ordering::Relaxed);
        self.prediction.store(prediction, Ordering::Relaxed);

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        self.timestamp.store(now, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn update_prediction(&self, prediction: f64) {
        self.prediction.store(prediction, Ordering::Relaxed);

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        self.timestamp.store(now, Ordering::Relaxed);
    }


    /// Return a snapshot of current values atomically
    #[inline(always)]
    pub fn snapshot(&self) -> (f64, f64, f64, u64) {
        (
            self.fair_value.load(Ordering::Relaxed),
            self.mid_price.load(Ordering::Relaxed),
            self.prediction.load(Ordering::Relaxed),
            self.timestamp.load(Ordering::Relaxed),
        )
    }
}
