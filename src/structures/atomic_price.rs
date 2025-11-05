use std::sync::atomic::{AtomicU64, Ordering};
use atomic_float::AtomicF64; // Add `atomic_float = "1.0"` to Cargo.toml

/// 🟢 AtomicPriceState: lock-free top-of-book price storage
#[derive(Default)]
pub struct AtomicPriceState {
    pub bid_px: AtomicF64,
    pub bid_sz: AtomicF64,
    pub ask_px: AtomicF64,
    pub ask_sz: AtomicF64,
    pub ts: AtomicU64,
}

impl AtomicPriceState {
    /// Update all fields atomically (lock-free)
    pub fn update(&self, bid_px: f64, bid_sz: f64, ask_px: f64, ask_sz: f64, ts: u64) {
        self.bid_px.store(bid_px, Ordering::Relaxed);
        self.bid_sz.store(bid_sz, Ordering::Relaxed);
        self.ask_px.store(ask_px, Ordering::Relaxed);
        self.ask_sz.store(ask_sz, Ordering::Relaxed);
        self.ts.store(ts, Ordering::Relaxed);
    }

    /// ✅ Update only bid side
    pub fn update_bid(&self, bid_px: f64, bid_sz: f64, ts: u64) {
        self.bid_px.store(bid_px, Ordering::Relaxed);
        self.bid_sz.store(bid_sz, Ordering::Relaxed);
        self.ts.store(ts, Ordering::Relaxed);
    }

    /// ✅ Update only ask side
    pub fn update_ask(&self, ask_px: f64, ask_sz: f64, ts: u64) {
        self.ask_px.store(ask_px, Ordering::Relaxed);
        self.ask_sz.store(ask_sz, Ordering::Relaxed);
        self.ts.store(ts, Ordering::Relaxed);
    }

    /// Snapshot of the current state (lock-free read)
    pub fn snapshot(&self) -> (f64, f64, f64, f64, u64) {
        (
            self.bid_px.load(Ordering::Relaxed),
            self.bid_sz.load(Ordering::Relaxed),
            self.ask_px.load(Ordering::Relaxed),
            self.ask_sz.load(Ordering::Relaxed),
            self.ts.load(Ordering::Relaxed),
        )
    }

    /// 🖨️ Print current bid/ask snapshot in a clean format
    pub fn print_snapshot(&self) {
        let (bid_px, bid_sz, ask_px, ask_sz, ts) = self.snapshot();
        println!(
            "📊 Snapshot → bid {:.2} ({:.4}) / ask {:.2} ({:.4}) | ts {}",
            bid_px, bid_sz, ask_px, ask_sz, ts
        );
    }

    /// 🟢 Convenience getters
    pub fn bid(&self) -> f64 {
        self.bid_px.load(Ordering::Relaxed)
    }

    pub fn ask(&self) -> f64 {
        self.ask_px.load(Ordering::Relaxed)
    }

    pub fn bid_size(&self) -> f64 {
        self.bid_sz.load(Ordering::Relaxed)
    }

    pub fn ask_size(&self) -> f64 {
        self.ask_sz.load(Ordering::Relaxed)
    }

    pub fn mid(&self) -> f64 {
        let bid = self.bid();
        let ask = self.ask();
        if bid > 0.0 && ask > 0.0 {
            (bid + ask) / 2.0
        } else {
            0.0
        }
    }

    pub fn spread(&self) -> f64 {
        let bid = self.bid();
        let ask = self.ask();
        if ask > bid { ask - bid } else { 0.0 }
    }
}
