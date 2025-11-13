use std::{
    fs,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    sync::Arc,
};

use chrono::Local;
use core_affinity::CoreId;
use crossbeam::channel::{bounded, Receiver, Sender, TryRecvError};
use serde::Deserialize;
use tungstenite::{connect, Message as WsMessage};
use url::Url;

use onnxruntime::{
    environment::Environment,
    session::Session,
    GraphOptimizationLevel,
    tensor::OrtOwnedTensor,
    ndarray::Array,
};

use crate::strategies::quoter::quote_strategy;
use crate::structures::{AtomicFeatures, AtomicPriceState, AtomicTheo, AtomicStrategy, OrderBook};

// ==============================
// Timestamp helpers
// ==============================
#[inline(always)]
fn ts_wallclock() -> String {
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
// Channel message
// ==============================
#[derive(Clone)]
struct InferMsg {
    sym: String,      // e.g. "ETHUSDT"
    feat: Vec<f32>,   // feature buffer aligned with model
    recv_us: u128,    // when WS text was received (local)
}

// ==============================
// Binance trade payload (spot & fut share same fields here)
// ==============================
#[derive(Debug, Deserialize)]
struct BinanceTrade {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    qty: String,
    #[serde(rename = "m")]
    maker: bool,
    #[serde(rename = "T")]
    trade_time: u64,
}

fn parse_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse::<f64>().ok()?;
    let qty = t.qty.parse::<f64>().ok()?;
    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

// ==============================
// WS loop template (blocking, with reconnect)
// ==============================
fn run_ws_loop_blocking(
    ws_url: &str,
    log_tag: &str,
    sym_key_for_features: &str,
    feature_file: &str,
    features: &Arc<AtomicFeatures>,
    spot_state: Arc<AtomicPriceState>,
    perp_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    tx: Sender<InferMsg>,
    source: &'static str,   // "spot" or "fut"
) {
    // ✅ Removed per-thread initialization (done once before spawn)
    let feature_json = fs::read_to_string(feature_file)
        .unwrap_or_else(|_| panic!("❌ Missing feature list file: {}", feature_file));
    let feature_names: Vec<String> =
        serde_json::from_str(&feature_json).expect("❌ Invalid JSON feature list");
    let mut feat_buffer = vec![0.0f32; feature_names.len()];

    let mut backoff_ms = 200u64;

    loop {
        println!("🌐 [{}] Connecting → {}", log_tag, ws_url);

        match connect(Url::parse(ws_url).expect("bad ws url")) {
            Ok((mut socket, _resp)) => {
                println!("✅ [{}] Connected", log_tag);
                backoff_ms = 200;

                loop {
                    match socket.read_message() {
                        Ok(WsMessage::Text(text)) => {
                            let recv_us = ts_now_us();
                        
                            if let Some((sym_msg, price, qty, side, _ts)) = parse_trade(&text) {
                                // 🧩 Log the parsed trade
                                //println!(
                                //    "💬 [{}] Trade event → sym={} side={} price={:.4} qty={:.4}",
                                //    log_tag, sym_msg, side, price, qty
                                //);
                        
                                // 🧠 Update features
                                features.update_after_trade_atomic(
                                    sym_key_for_features,
                                    &spot_state,
                                    &perp_state,
                                    &spans,
                                    price,
                                    qty,
                                    &side,
                                    source,
                                );
                        
                                // 🔍 Optional: print snapshot of top N features
                                //let snapshot = features.snapshot();
                                //let mut keys: Vec<_> = snapshot.iter().map(|kv| kv.key().clone()).collect();
                                //keys.sort();
                                //println!("📊 [{}] Feature snapshot ({} total):", log_tag, snapshot.len());
                                //for k in keys.iter().take(8) {
                                //    if let Some(v) = snapshot.get(k) {
                                //        println!("  {:<40} = {:.6}", k, *v);
                                //    }
                                //}
                        
                                // 🧮 Fill the ONNX feature buffer
                                features.fill_feature_buffer(&feature_names, &mut feat_buffer);
                        
                                // 📨 Send to inference thread
                                if tx
                                    .send(InferMsg {
                                        sym: sym_msg,
                                        feat: feat_buffer.clone(),
                                        recv_us,
                                    })
                                    .is_err()
                                {
                                    eprintln!("⚠️ [{}] Inference thread disconnected", log_tag);
                                    break;
                                }
                            }
                        }
                        Ok(WsMessage::Ping(p)) => { let _ = socket.write_message(WsMessage::Pong(p)); }
                        Ok(WsMessage::Close(_)) => {
                            eprintln!("⚠️ [{}] WS closed, will reconnect…", log_tag);
                            break;
                        }
                        Err(e) => {
                            eprintln!("❌ [{}] WS error: {:?}, reconnecting…", log_tag, e);
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => eprintln!("❌ [{}] Connect error: {:?} — backoff {}ms", log_tag, e, backoff_ms),
        }

        thread::sleep(Duration::from_millis(backoff_ms));
        backoff_ms = (backoff_ms * 2).min(5_000);
    }
}

// ==============================
// Inference loop (single model/strategy driver)
// ==============================
fn run_combined_inference_loop(
    symbol: &str,                 // "ETH"
    rx: Receiver<InferMsg>,
    theo: Arc<AtomicTheo>,
    strategy: Arc<AtomicStrategy>,
    orders: Arc<OrderBook>,
    quote_state: Arc<AtomicPriceState>,
    spot_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    model_path: &str,
) {
    // ONNX init
    let model_path_static: &'static str = Box::leak(model_path.to_string().into_boxed_str());
    let environment: &'static Environment = Box::leak(Box::new(
        Environment::builder().with_name("combined-infer-env").build().unwrap(),
    ));
    let mut session = environment
        .new_session_builder()
        .unwrap()
        .with_optimization_level(GraphOptimizationLevel::Basic)
        .unwrap()
        .with_model_from_file(model_path_static)
        .unwrap_or_else(|_| panic!("❌ Failed to load model file: {}", model_path_static));

    let sym_upper = symbol.to_uppercase();
    println!("🧠 [{}] Combined inference ready", sym_upper);

    loop {
        let first = match rx.recv() {
            Ok(m) => m,
            Err(_) => {
                eprintln!("⚠️ [{}] inference channel closed", sym_upper);
                return;
            }
        };
        let mut latest = first;
        loop {
            match rx.try_recv() {
                Ok(next) => latest = next,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    eprintln!("⚠️ [{}] inference channel closed", sym_upper);
                    return;
                }
            }
        }

        let InferMsg { sym, feat, recv_us } = latest;

        let t0 = Instant::now();
        let input = Array::from_shape_vec((1, feat.len()), feat)
            .expect("❌ ndarray build failed");
        let preds: Vec<OrtOwnedTensor<f32, _>> = session.run(vec![input]).expect("❌ ONNX failed");
        let pred = preds[0].as_slice().unwrap()[0] as f64;
        let infer_ms = t0.elapsed().as_micros() as f64 / 1000.0;

        theo.update_prediction(pred);

        let mid_spot = spot_state.mid();
        let mid_fx = fx_state.mid();
        let mid =mid_spot/mid_fx;
        let tick_size = 0.01;
        let mkt = format!("{}-EUR", sym_upper);
        // ✅ Reactivate quoting logic
        quote_strategy(
            &mkt,
            mid,
            pred,
            quote_state.clone(),
            orders.clone(),
            theo.clone(),
            strategy.clone(),
            tick_size,
        );
        let done_us = ts_now_us();
        let latency_us = done_us.saturating_sub(recv_us);
        //println!(
        //    "📈 [{}] pred={:.6} | infer={:.3} ms | latency={}µs | mid={:.2}",
        //    sym, pred, infer_ms, latency_us, mid
        //);
    }
}

// ====================================================================
// Public entrypoint: spawn SPOT + FUT WS threads + single inference
// ====================================================================
pub fn spawn_binance_spot_and_fut_sync(
    symbol: String,
    spot_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    perp_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    theo: Arc<AtomicTheo>,
    strategy: Arc<AtomicStrategy>,
    orders: Arc<OrderBook>,
) {
    let cores = core_affinity::get_core_ids().expect("Failed to get core IDs");
    let ws_core_shared = cores.get(1).cloned().unwrap_or(CoreId { id: 1 }); // shared for SPOT + FUT + features
    let infer_core     = cores.get(2).cloned().unwrap_or(CoreId { id: 2 });

    let (tx, rx): (Sender<InferMsg>, Receiver<InferMsg>) = bounded(4096);
    let features = Arc::new(AtomicFeatures::default());

    // ✅ Initialize features before WS starts
    let sym_lower_usdt = format!("{}usdt",symbol.to_lowercase());
    features.initialize_features_for_symbol(&sym_lower_usdt, &spans);

    // thread: SPOT WS
    {
        let symbol = symbol.clone();
        let features = features.clone();
        let spans = spans.clone();
        let tx = tx.clone();

        let sym_lower_usdt = sym_lower_usdt.to_lowercase();
        let sym_upper_spot = symbol.to_uppercase();
        let ws_url = format!("wss://stream.binance.com:9443/ws/{}@trade", sym_lower_usdt);
        let feat_file = format!("models/lgbm_{}_spot_trades_features3.json", sym_lower_usdt);

        let spot_state = spot_state.clone();
        let perp_state = perp_state.clone();

        thread::spawn(move || {
            core_affinity::set_for_current(ws_core_shared);
            let log_tag = format!("{}[SPOT]", sym_upper_spot);
            run_ws_loop_blocking(
                &ws_url,
                &log_tag,
                &sym_lower_usdt,
                &feat_file,
                &features,
                spot_state,
                perp_state,
                spans,
                tx,
                "spot",
            );
        });
    }

    // thread: FUT WS
    {
        let symbol = symbol.clone();
        let features = features.clone();
        let spans = spans.clone();
        let tx = tx.clone();

        let sym_lower_usdt = sym_lower_usdt.to_lowercase();
        let sym_lower_fut = symbol.to_lowercase();
        let sym_upper_fut = symbol.to_uppercase();
        let ws_url = format!("wss://fstream.binance.com/ws/{}usdt@trade", sym_lower_fut);
        let feat_file = format!("models/lgbm_{}usdt_spot_trades_features3.json", sym_lower_fut);

        let spot_state = spot_state.clone();
        let perp_state = perp_state.clone();

        thread::spawn(move || {
            core_affinity::set_for_current(ws_core_shared);
            let log_tag = format!("{}[FUT]", sym_upper_fut);
            run_ws_loop_blocking(
                &ws_url,
                &log_tag,
                &sym_lower_usdt,
                &feat_file,
                &features,
                spot_state,
                perp_state,
                spans,
                tx,
                "fut",
            );
        });
    }

    // thread: combined inference (core 2)
    {
        let symbol = symbol.clone();
        let theo = theo.clone();
        let strategy = strategy.clone();
        let orders = orders.clone();
        let bv_state = bv_state.clone();
        let spot_state = spot_state.clone();
        let fx_state = fx_state.clone();

        let model_path = format!("models/lgbm_{}usdt_spot_trades3.onnx", symbol.to_lowercase());

        thread::spawn(move || {
            core_affinity::set_for_current(infer_core);
            run_combined_inference_loop(
                &symbol,
                rx,
                theo,
                strategy,
                orders,
                bv_state,
                spot_state,
                fx_state,
                &model_path,
            );
        });
    }

    println!("🚀 Spawned Spot + Futures + Features on core 1, Inference on core 2 for {}", symbol.to_uppercase());
}
