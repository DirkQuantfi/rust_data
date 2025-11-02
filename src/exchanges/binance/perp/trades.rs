use std::{
    fs,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};



use chrono::Local;
use core_affinity::CoreId;
use futures_util::stream::StreamExt;
use serde::Deserialize;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use std::sync::atomic::Ordering;

use onnxruntime::{
    environment::Environment,
    session::Session,
    GraphOptimizationLevel,
    tensor::OrtOwnedTensor,
    ndarray::Array,
};

//use crate::strategy::update_orders;
use crate::strategies::dimer::dimer_strategy;
use crate::strategies::taker::taker_strategy;
use crate::strategies::quoter::update_orders;

use crate::structures::{AtomicFeatures, AtomicPriceState, AtomicTheo};
use crate::structures::AtomicStrategy;
use crate::structures::OrderBook;


// ==============================
// Timestamp helpers
// ==============================
#[inline(always)]
fn ts_wallclock() -> String {
    // Format: HH:MM:SS.microseconds (local time)
    let now = Local::now();
    format!("{}", now.format("%H:%M:%S%.6f"))
}

#[inline(always)]
fn ts_now_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros()
}

// ==============================
// Messages sent to inference
// ==============================
#[derive(Clone)]
struct InferMsg {
    sym: String,
    feat: Vec<f32>, // ordered buffer aligned with feature_names
    recv_us: u128,  // local microsecond timestamp when WS text arrived
}

// ==============================
// Trade parsing
// ==============================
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

pub fn parse_binance_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceFutTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse::<f64>().ok()?;
    let qty = t.qty.parse::<f64>().ok()?;
    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

// ==============================
// Trades loop (WS → features → buffer → send)
// ==============================
pub fn spawn_trades_loop( 
    symbol: String,                         // e.g. "ETH"
    perp_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    ws_core: CoreId,
    tx: mpsc::Sender<InferMsg>,            // { sym, feat, recv_us }
) {
    std::thread::spawn(move || {
        core_affinity::set_for_current(ws_core);
        let start_us = ts_now_us();

        // Single-thread runtime
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let sym_upper = symbol.to_uppercase();   // "ETH"
            let full_sym = format!("{}USDT", sym_upper); // "ETHUSDT"

            let stream_url = format!(
                "wss://fstream.binance.com/ws/{}usdt@trade",
                sym_upper.to_lowercase()
            );

            // --- Load feature list ---
            let feature_path = format!("models/lgbm_perp_{}USDT_TRADES_features.json", sym_upper);
            let feature_json = fs::read_to_string(&feature_path)
                .unwrap_or_else(|_| panic!("❌ Missing feature list: {}", feature_path));
            let feature_names: Vec<String> =
                serde_json::from_str(&feature_json).expect("❌ Invalid JSON feature list");

            // --- Initialize features ---
            let features = Arc::new(AtomicFeatures::default());
            features.initialize_features_for_symbol(&sym_upper, &spans);
            println!(
                "✅ [{}][{}] Features initialized ({} names)",
                ts_wallclock(),
                sym_upper,
                feature_names.len()
            );

            // Preallocate buffer
            let mut feat_buffer = vec![0.0f32; feature_names.len()];

            println!(
                "🌐 [{}][{}] Connecting trade WS → {}",
                ts_wallclock(),
                full_sym,
                stream_url
            );

            match connect_async(&stream_url).await {
                Ok((ws_stream, _)) => {
                    println!(
                        "✅ [{}][{}] Trade WS connected",
                        ts_wallclock(),
                        full_sym
                    );
                    let (_write, mut read) = ws_stream.split();

                    loop {
                        match tokio::time::timeout(Duration::from_nanos(100), read.next()).await {
                            Ok(Some(Ok(WsMessage::Text(text)))) => {
                                let t_recv_us = ts_now_us();
                                let rel_us = t_recv_us.saturating_sub(start_us);

                                //println!("📥 [{}][{}][+{:06}µs] Raw: {}", ts_wallclock(), full_sym, rel_us, text);

                                if let Some((sym_msg, price, qty, side, ts_exch)) =
                                    parse_binance_trade(&text)
                                {
                                    //println!("💹 [{}][{}][+{:06}µs] Trade p:{:.2} q:{:.3} s:{} exch_t:{}", ts_wallclock(), sym_msg, rel_us, price, qty, side, ts_exch);


                                    // ✅ Safe feature update
                                    features.update_after_trade_atomic(
                                        &symbol, // use pre-initialized full symbol
                                        &perp_state,
                                        &spans,
                                        price,
                                        qty,
                                        &side,
                                    );

                                    features.fill_feature_buffer(&feature_names, &mut feat_buffer);

                                    if feat_buffer.iter().all(|&v| v == 0.0) {
                                        eprintln!(
                                            "⚠️ [{}][{}] feature buffer all zeros (no update yet?)",
                                            ts_wallclock(),
                                            sym_msg
                                        );
                                    
                                        // --- Print the live internal state from AtomicFeatures ---
                                        let snap = features.snapshot();
                                        eprintln!(
                                            "📸 [{}][{}] features.snapshot() ({} entries):",
                                            ts_wallclock(),
                                            sym_msg,
                                            snap.len()
                                        );
                                        for entry in snap.iter() {
                                            eprintln!("   • {} = {:.6}", entry.key(), entry.value());
                                        }
                                    
                                        // --- Print exported feature buffer values ---
                                        eprintln!(
                                            "📊 [{}][{}] feature buffer ({} entries):",
                                            ts_wallclock(),
                                            sym_msg,
                                            feat_buffer.len()
                                        );
                                        for (name, val) in feature_names.iter().zip(feat_buffer.iter()) {
                                            eprintln!("   • {} = {:.6}", name, val);
                                        }
                                    }

                                    if tx
                                        .send(InferMsg {
                                            sym: sym_msg.clone(),
                                            feat: feat_buffer.clone(),
                                            recv_us: t_recv_us,
                                        })
                                        .is_err()
                                    {
                                        eprintln!(
                                            "⚠️ [{}][{}] Inference thread disconnected",
                                            ts_wallclock(),
                                            sym_msg
                                        );
                                        break;
                                    }
                                }
                            }
                            Ok(Some(Ok(_))) => {}
                            Ok(Some(Err(e))) => {
                                eprintln!(
                                    "❌ [{}][{}] WS read error: {:?}",
                                    ts_wallclock(),
                                    full_sym,
                                    e
                                );
                                break;
                            }
                            Ok(None) => {
                                eprintln!(
                                    "⚠️ [{}][{}] WS stream ended",
                                    ts_wallclock(),
                                    full_sym
                                );
                                break;
                            }
                            Err(_) => {} // timeout, continue
                        }
                    }
                }
                Err(e) => eprintln!(
                    "❌ [{}][{}] WS connect error: {:?}",
                    ts_wallclock(),
                    full_sym,
                    e
                ),
            }
        });
    });
}


/// 🧮 Inference + order control loop
pub fn spawn_inference_loop(
    symbol: String,                       // e.g. "ETH"
    infer_core: CoreId,
    rx: mpsc::Receiver<InferMsg>,
    theo: Arc<AtomicTheo>,                // ✅ shared atomic theo
    strategy: Arc<AtomicStrategy>,        // ✅ atomic strategy
    orders: Arc<OrderBook>,               // ✅ shared atomic orderbook
    perp_state: Arc<AtomicPriceState>,    // ✅ live market price state
    fx_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,      // ✅ Bitvavo market state
) {
    thread::spawn(move || {
        core_affinity::set_for_current(infer_core);

        let start_us = ts_now_us();
        let sym_upper = symbol.to_uppercase();

        // Load ONNX model for this symbol
        let model_path = format!("models/lgbm_perp_{}USDT_TRADES.onnx", sym_upper);
        let model_path_static: &'static str = Box::leak(model_path.into_boxed_str());
        let environment: &'static Environment = Box::leak(Box::new(
            Environment::builder().with_name("inference-env").build().unwrap(),
        ));
        let mut session = environment
            .new_session_builder()
            .unwrap()
            .with_optimization_level(GraphOptimizationLevel::Basic)
            .unwrap()
            .with_model_from_file(model_path_static)
            .unwrap_or_else(|_| panic!("❌ Failed to load model file: {}", model_path_static));

        // Inference loop
        while let Ok(first) = rx.recv() {
            // Drain → keep only newest
            let mut latest = first;
            while let Ok(next) = rx.try_recv() {
                latest = next;
            }

            let InferMsg { sym, feat, recv_us } = latest;

            // 🧠 Run inference
            let t0 = Instant::now();
            let input = Array::from_shape_vec((1, feat.len()), feat)
                .expect("❌ ndarray build failed");
            let preds: Vec<OrtOwnedTensor<f32, _>> =
                session.run(vec![input]).expect("❌ ONNX inference failed");
            let pred = preds[0]
                .as_slice()
                .expect("❌ output slice")
                .first()
                .copied()
                .unwrap_or(0.0) as f64;
            let infer_ms = t0.elapsed().as_micros() as f64 / 1000.0;

            // Timing
            let done_us = ts_now_us();
            let end2end_us = done_us.saturating_sub(recv_us);
            let rel_us = done_us.saturating_sub(start_us);

            // Update theo prediction
            theo.update_prediction(pred);

            // Pull live mid-price from perpetual & FX
            let mid_perp = perp_state.mid();
            let mid_fx = fx_state.mid();
            let mid = mid_perp / mid_fx;

            // Pull tick size from strategy
            let tick_size = 0.01;

            /// Call taker (IOC) strategy (atomic)
            update_orders(
                &symbol,
                mid,
                pred,
                bv_state.clone(),
                orders.clone(),
                theo.clone(),
                strategy.clone(),
                tick_size,
            );
            

            println!("🧮 [{}][{}][+{:06}µs] Pred {:.6} | took {:.3} ms | end2end {}µs | mid {:.2}", ts_wallclock(), sym, rel_us, pred, infer_ms, end2end_us, mid);

        }

        eprintln!("⚠️ [{}][{}USDT] Inference receiver closed", ts_wallclock(), sym_upper);
    });
}

/// 🧩 Wrapper: spawns both the Binance WebSocket (trades loop)
/// and the inference thread pinned to separate CPU cores.
pub fn spawn_binance_futures_trade_ws_pinned(
    symbol: String,                        // e.g. "ETH"
    perp_state: Arc<AtomicPriceState>,     // market price state
    fx_state: Arc<AtomicPriceState>,       // FX conversion
    bv_state: Arc<AtomicPriceState>,       // Bitvavo market tick
    spans: Vec<usize>,
    theo: Arc<AtomicTheo>,                 // shared theo
    strategy: Arc<AtomicStrategy>,         // ✅ shared atomic strategy
    orders: Arc<OrderBook>,                // shared atomic orderbook
) {
    let cores = core_affinity::get_core_ids().expect("Failed to get core IDs");
    let ws_core = cores[1];
    let infer_core = cores[0];

    let (tx, rx) = mpsc::channel::<InferMsg>();

    // Spawn WS → feature generator
    spawn_trades_loop(
        symbol.clone(),
        perp_state.clone(),
        spans.clone(),
        ws_core,
        tx,
    );

    // Inference + order management
    spawn_inference_loop(
        symbol.clone(),
        infer_core,
        rx,
        theo.clone(),
        strategy.clone(),
        orders.clone(),
        perp_state.clone(),
        fx_state.clone(),
        bv_state.clone(),
    );
}

