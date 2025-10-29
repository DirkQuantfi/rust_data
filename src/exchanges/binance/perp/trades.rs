
use std::{
    sync::atomic::Ordering,
    collections::HashMap,
    time::{Instant, Duration, SystemTime, UNIX_EPOCH},
};

use std::sync::Arc;
use tokio::sync::Mutex;


use atomic_float::AtomicF64;
use chrono::Utc;
use core_affinity::CoreId;
use futures_util::stream::StreamExt;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use serde::Deserialize;

use crate::structures::{AtomicPriceState, Strategy, OrderBook, AtomicTheo, AtomicFeatures};
use onnxruntime::{environment::Environment, session::Session, GraphOptimizationLevel, tensor::OrtOwnedTensor,ndarray::Array,};
 

use dashmap::DashMap;
use ort::value::Tensor;
use ort::tensor::Shape;
use std::fs;                  // For reading feature JSON


pub fn spawn_binance_futures_trade_ws_pinned(
    symbol: String,
    perp_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    theo: Arc<AtomicTheo>,
    core: CoreId,
) {
    std::thread::spawn(move || {
        println!("🚀 Spawning Binance trade thread for {symbol}");

        core_affinity::set_for_current(core);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let sym_upper = symbol.to_uppercase();
            let stream_url =
                format!("wss://fstream.binance.com/ws/{}usdt@aggTrade", sym_upper.to_lowercase());
            println!("🌐 Connecting to Binance Trade WS for {} → {}", sym_upper, stream_url);

            // --- Load ONNX session + features ---
            let model_path = format!("models/lgbm_perp_{}USDT_TRADES.onnx", sym_upper);
            let feature_path = format!("models/lgbm_perp_{}USDT_TRADES_features.json", sym_upper);

            let model_path_static: &'static str = Box::leak(model_path.into_boxed_str());
            let environment: &'static Environment = Box::leak(Box::new(
                Environment::builder()
                    .with_name("trading-env")
                    .build()
                    .unwrap(),
            ));

            let mut session = environment
                .new_session_builder()
                .unwrap()
                .with_optimization_level(GraphOptimizationLevel::Basic)
                .unwrap()
                .with_model_from_file(model_path_static)
                .unwrap_or_else(|_| panic!("❌ Failed to load model file: {}", model_path_static));

            let feature_json = fs::read_to_string(&feature_path)
                .unwrap_or_else(|_| panic!("❌ Missing feature list: {}", feature_path));
            let feature_names: Vec<String> =
                serde_json::from_str(&feature_json).expect("❌ Invalid JSON feature list");

            let features = Arc::new(AtomicFeatures::default());
            features.initialize_features_for_symbol(&symbol, &spans);
            println!("✅ Initialized features for symbol: {}", symbol);

            let mut feat_buffer = vec![0.0f32; feature_names.len()];

            // --- Connect WS ---
            println!("🔌 [{}] Attempting WS connect...", sym_upper);
            match connect_async(&stream_url).await {
                Ok((ws_stream, _)) => {
                    println!("✅ Pinned Trade WS connected for {} → {}", sym_upper, stream_url);
                    let (_write, mut read) = ws_stream.split();

                    loop {
                        match tokio::time::timeout(Duration::from_nanos(10), read.next()).await {
                            Ok(Some(Ok(WsMessage::Text(text)))) => {
                                //println!("📥 [{}] Received message: {}", sym_upper, &text);

                                match parse_binance_trade(&text) {
                                    Some((sym, price, qty, side, ts)) => {
                                        println!(
                                            "💹 [{}] Parsed trade → p:{:.2} q:{:.3} s:{} t:{}",
                                            sym, price, qty, side, ts
                                        );

                                        // Update features
                                        features.update_after_trade_atomic(
                                            &symbol,
                                            &perp_state,
                                            &spans,
                                            price,
                                            qty,
                                            &side,
                                        );

                                        // Fill feature buffer
                                        features.fill_feature_buffer(&feature_names, &mut feat_buffer);

                                        // Inference
                                        if let Some((pred_val, infer_time_ms)) =
                                            run_inference_sync(&sym, &feat_buffer, &mut session)
                                        {
                                            println!(
                                                "🧮 [{}] Pred {:.6} | took {:.3} ms",
                                                sym, pred_val, infer_time_ms
                                            );
                                        } else {
                                            println!("⚠️ [{}] Inference failed", sym);
                                        }
                                    }
                                    None => {
                                        eprintln!("⚠️ [{}] Failed to parse trade JSON", sym_upper);
                                    }
                                }
                            }
                            Ok(Some(Ok(msg))) => {
                                println!("🪶 [{}] Non-text message: {:?}", sym_upper, msg);
                            }
                            Ok(Some(Err(e))) => {
                                eprintln!("❌ [{}] WS read error: {:?}", sym_upper, e);
                                break;
                            }
                            Ok(None) => {
                                println!("⚠️ [{}] WS stream closed", sym_upper);
                                break;
                            }
                            Err(_) => {
                                println!("⏳ [{}] Timeout waiting for trade messages", sym_upper);
                            }
                        }
                    }
                }
                Err(e) => eprintln!("❌ Trade WS connection error for {}: {:?}", sym_upper, e),
            }

            println!("🚪 [{}] Trade loop ended", sym_upper);
        });
    });
}




/// Handle a single Binance Futures trade message (atomic)
pub async fn handle_trade_msg(
    text: &str,
    symbol: &str,
    perp_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,
    strat: Arc<Mutex<Strategy>>,
    spans: Vec<usize>,
    orders: Arc<Mutex<OrderBook>>,
    theo: Arc<AtomicTheo>,
    features: Arc<AtomicFeatures>, // optional, for feature updates
) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros();

    if let Some((sym, price, qty, side, ts)) = parse_binance_trade(text) {
        // --- 1️⃣ Update atomic trade state ---

        
        features.update_after_trade_atomic(symbol, &perp_state, &spans, price, qty, &side);
        let values_snapshot = features.snapshot(); // DashMap<String, f64>

   
        
 
        // --- 3️⃣ Update fair value (example) ---
        let symb_mid = perp_state.mid(); 
        let fx_mid = fx_state.mid();
        let bv_mid = bv_state.mid();

        let symb_eur_mid = if fx_mid > 0.0 { symb_mid / fx_mid } else { 0.0 };
        let fair_value = symb_eur_mid; // apply your logic/predictions as needed
        theo.update(fair_value, fx_mid, 0.0); // placeholder pred_val = 0.0

        // --- 4️⃣ Optional logging ---
        let latency = now as i128 - ts as i128 * 1000;
        println!(
            "📡 [{}] trade price {:.2} qty {:.3} side {} | exch→local {} μs",
            symbol, price, qty, side, latency
        );

        // --- 5️⃣ Optionally trigger strategy/orders ---
        // Example: spawn async update
        let orders_cl = orders.clone();
        let strat_cl = strat.clone();
        tokio::spawn(async move {
            // update_orders(symbol, fair_value, ts, orders_cl, strat_cl).await;
        });
    } else {
        eprintln!("⚠️ [{}] Failed to parse trade message: {}", symbol, text);
    }
}


pub fn parse_binance_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceFutTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse::<f64>().ok()?;
    let qty = t.qty.parse::<f64>().ok()?;
    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

#[derive(Debug, Deserialize)]
pub struct BinanceFutTrade {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "q")]
    pub qty: String,
    #[serde(rename = "m")]
    pub maker: bool,
    #[serde(rename = "T")]
    pub trade_time: u64,
}


// ----------------------------------------------
//  TRADE HANDLER (MAIN LOGIC)
// ----------------------------------------------

#[inline(always)]
fn ts_us() -> String {
    let now = Utc::now();
    format!("{}", now.format("%Y-%m-%dT%H:%M:%S%.6f"))
}


// ----------------------------------------------
//  INFERENCE FUNCTION
// ----------------------------------------------

pub const DEBUG_INFERENCE: bool = false;
/// Run ONNX inference on a prepared `feat_buffer`
/// (no allocations, no lookups)
pub async fn run_inference(
    sym: &str,
    feat_buffer: &[f32],
    session: Arc<Mutex<Session<'static>>>,
) -> Option<(f64, f64)> {
    let t_infer_start = Instant::now();

    // Build input tensor (1 × N)
    let input_array = Array::from_shape_vec((1, feat_buffer.len()), feat_buffer.to_vec()).ok()?;

    // Lock the session, run inference, then clone the output before dropping the lock
    let output_data: Vec<f32> = {
        let mut sess = session.lock().await;
        let outputs: Vec<OrtOwnedTensor<f32, _>> = sess.run(vec![input_array]).ok()?;
        let output_tensor = &outputs[0];
        let output_slice = output_tensor.as_slice()?; // directly returns Option<&[f32]>
        output_slice.to_vec() // clone into owned Vec<f32>
    }; // <- sess dropped cleanly here

    // Extract scalar result
    let pred_val = *output_data.first().unwrap_or(&0.0) as f64;
    let infer_time_ms = t_infer_start.elapsed().as_micros() as f64 / 1000.0;

    if DEBUG_INFERENCE {
        println!(
            "✅ [{}] Pred: {:.6} (took {:.3} ms)",
            sym, pred_val, infer_time_ms
        );
    }

    Some((pred_val, infer_time_ms))
}

pub fn run_inference_sync(
    sym: &str,
    feat_buffer: &[f32],
    session: &mut Session<'static>,
) -> Option<(f64, f64)> {
    let t_infer_start = Instant::now();

    // Prepare input tensor
    let input_array = Array::from_shape_vec((1, feat_buffer.len()), feat_buffer.to_vec()).ok()?;

    // Direct ONNX inference
    let outputs: Vec<OrtOwnedTensor<f32, _>> = session.run(vec![input_array]).ok()?;
    let output_tensor = &outputs[0];
    let output_slice = output_tensor.as_slice()?;
    let pred_val = *output_slice.first().unwrap_or(&0.0) as f64;

    let infer_time_ms = t_infer_start.elapsed().as_micros() as f64 / 1000.0;
    Some((pred_val, infer_time_ms))
}