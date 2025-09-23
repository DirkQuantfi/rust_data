use std::sync::mpsc::Receiver;
use std::thread;
use crate::prediction::TheoEngine;

// Define a Tick struct if you haven't already
pub struct Tick {
    pub sym: String,
    pub bid: f64,
    pub bid_sz: f64,
    pub ask: f64,
    pub ask_sz: f64,
}

/// Spawn a dedicated ONNX inference thread for processing price ticks
pub fn spawn_inference_thread(rx_tick: Receiver<Tick>, symbols: Vec<String>, ema_windows: Vec<usize>, ret_windows: Vec<usize>, model_path: &str, features_path: &str) {
    thread::spawn(move || {
        // Initialize TheoEngine
        let mut engine = TheoEngine::new(symbols, ema_windows, ret_windows, model_path, features_path)
            .expect("Failed to initialize TheoEngine");

        // Process incoming ticks
        for tick in rx_tick {
            if let Some(preds) = engine.process_price_update(&tick.sym, tick.bid, tick.bid_sz, tick.ask, tick.ask_sz) {
                println!("[TheoEngine] {} -> outputs {:?}", tick.sym, preds);
            }
        }
    });
}