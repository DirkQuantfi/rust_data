use std::{collections::HashMap, fs, sync::Arc};
use tokio::sync::{mpsc::UnboundedSender, Mutex};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMessage};
use futures_util::StreamExt;
use serde::Deserialize;
use ndarray::Array2;
use futures_util::SinkExt;
use std::time::Instant;

// ✅ ORT 2.x imports
use ort::tensor::Shape;
use ort::session::Session;
use ort::value::Tensor;

use crate::structures::{PriceState, Strategy, Features};

use dashmap::DashMap;
use lazy_static::lazy_static;

// --- Global caches to avoid duplicate printing ---
lazy_static! {
    pub static ref LAST_BOOK_BID: DashMap<String, f64> = DashMap::new();
    pub static ref LAST_BOOK_ASK: DashMap<String, f64> = DashMap::new();
}




/// Spawns Binance Futures WS listeners:
/// - @bookTicker → updates PriceState
/// - @trade      → updates features + runs inference
pub fn spawn_binance_futures_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    strat: Arc<Mutex<Strategy>>,
    features: Arc<Mutex<HashMap<String, Features>>>,
    ws_writer_bv: Arc<Mutex<UnboundedSender<WsMessage>>>,
    spans: Vec<usize>,
) {
    let _ = &strat;
    let _ = &ws_writer_bv;

    for symbol in symbols {
        let state_clone = state.clone();
        let features_clone = features.clone();
        let spans_clone = spans.clone();
        let sym_upper = symbol.to_uppercase();

        // 🧠 Load ONNX model and feature list per symbol
        let model_path = format!("models/lgbm_perp_{}_TRADES.onnx", sym_upper);
        let feature_path = format!("models/lgbm_perp_{}_TRADES_features.json", sym_upper);

        println!("🧠 Loading ONNX model for {} → {}", sym_upper, model_path);

        let session = Session::builder()
            .unwrap()
            .commit_from_file(&model_path)
            .unwrap_or_else(|_| panic!("❌ Failed to load model file: {}", model_path));

        // ✅ Load feature names
        let feature_json = fs::read_to_string(&feature_path)
            .unwrap_or_else(|_| panic!("❌ Missing feature list file: {}", feature_path));
        let feature_names: Vec<String> = serde_json::from_str(&feature_json)
            .unwrap_or_else(|_| panic!("❌ Failed to parse feature list JSON for {}", sym_upper));

        let session = Arc::new(Mutex::new(session));
        let feature_names = Arc::new(feature_names);

        tokio::spawn(async move {
            let sym_lower = symbol.to_lowercase();
            let stream_base = if sym_lower.ends_with("usdt") {
                sym_lower
            } else {
                format!("{}usdt", sym_lower)
            };

            let streams = vec![
                format!("wss://fstream.binance.com/ws/{}@bookTicker", stream_base),
                format!("wss://fstream.binance.com/ws/{}@trade", stream_base),
            ];

            for stream_url in streams {
                let state_inner = state_clone.clone();
                let features_inner = features_clone.clone();
                let spans_inner = spans_clone.clone();
                let session_inner = session.clone();
                let feature_names_inner = feature_names.clone();
                let sym_inner = sym_upper.clone();

                tokio::spawn(async move {
                    match connect_async(&stream_url).await {
                        Ok((ws_stream, _)) => {
                            println!("✅ Connected Futures WS for {} → {}", sym_inner, stream_url);
                            let (mut write, mut read) = ws_stream.split();

                            while let Some(msg) = read.next().await {
                                match msg {
                                    Ok(WsMessage::Text(text)) => {
                                        let lower_url = stream_url.to_lowercase();
                                        if lower_url.contains("@bookticker") {
                                            handle_bookticker_msg(&text, state_inner.clone()).await;
                                        } else if lower_url.contains("@trade") {
                                            handle_trade_msg(
                                                &text,
                                                &sym_inner,
                                                state_inner.clone(),
                                                features_inner.clone(),
                                                spans_inner.clone(),
                                                session_inner.clone(),
                                                feature_names_inner.clone(),
                                            )
                                            .await;
                                        }
                                    }
                                    Ok(WsMessage::Ping(payload)) => {
                                        let _ = write.send(WsMessage::Pong(payload)).await;
                                    }
                                    Ok(WsMessage::Close(frame)) => {
                                        println!("⚠️ WS closed: {:?}", frame);
                                        break;
                                    }
                                    Err(e) => {
                                        eprintln!("⚠️ WS error for {}: {:?}", sym_inner, e);
                                        break;
                                    }
                                    _ => {}
                                }
                            }

                            println!("⚠️ WS read loop ended for {}", sym_inner);
                        }
                        Err(e) => {
                            eprintln!("❌ Failed to connect Futures WS for {}: {:?}", sym_inner, e);
                        }
                    }
                });
            }
        });
    }
}

async fn handle_bookticker_msg(
    text: &str,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) {
    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_fut(text) {
        let mut map = state.lock().await;
        let entry = map.entry(format!("Futures-{}", sym)).or_default();
        
        entry.push_book(bid_px, bid_sz, ask_px, ask_sz, ts);

        let key = format!("Futures-{}", sym);
        let last_bid = LAST_BOOK_BID.get(&key).map(|v| *v);
        let last_ask = LAST_BOOK_ASK.get(&key).map(|v| *v);

        let bid_changed = last_bid.map_or(true, |v| (v - bid_px).abs() > 1e-8);
        let ask_changed = last_ask.map_or(true, |v| (v - ask_px).abs() > 1e-8);

        if bid_changed || ask_changed {
            println!(
                "📘 [{}] 🟢 bid={:.2} ({:.3}) | 🔴 ask={:.2} ({:.3}) | ts={}",
                sym, bid_px, bid_sz, ask_px, ask_sz, ts
            );
            LAST_BOOK_BID.insert(key.clone(), bid_px);
            LAST_BOOK_ASK.insert(key, ask_px);
        }
    }
}

pub async fn handle_trade_msg(
    text: &str,
    sym: &str,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    features: Arc<Mutex<HashMap<String, Features>>>,
    spans: Vec<usize>,
    session: Arc<Mutex<Session>>,
    feature_names: Arc<Vec<String>>,
) {
    let t_unpack = Instant::now();

    if let Some((_symbol, price, qty, side, ts)) = parse_binance_trade(text) {
        // 💥 Always print trade (colorized by aggressor side)
        if side == "buy" {
            println!("💥 [{}] 🟢 trade={} {:.3} @ {:.2} (ts={})", sym, side, qty, price, ts);
        } else {
            println!("💥 [{}] 🔴 trade={} {:.3} @ {:.2} (ts={})", sym, side, qty, price, ts);
        }

        // --- 1️⃣ Update trade buffer
        {
            let mut map = state.lock().await;
            let entry = map.entry(format!("Futures-{}USDT", sym)).or_default();
            entry.push_trade(price, qty, side.clone(), ts);
        }

        // --- 2️⃣ Snapshot latest price state
        let ps_snapshot = {
            let map = state.lock().await;
            map.get(&format!("Futures-{}USDT", sym)).cloned()
        };

        let unpack_time = t_unpack.elapsed();

        // --- 3️⃣ Update features + run ONNX inference
        if let Some(ps) = ps_snapshot {
            let mut feat_map = features.lock().await;
            let entry = feat_map.entry(sym.to_string()).or_default();
            entry.update_from_price_state(sym, &ps, &spans, price, qty, &side);

          
            // --- Build ordered + filtered input tensor ---
            let mut feat_values = Vec::with_capacity(feature_names.len());
            for name in feature_names.iter() {
                match entry.values.get(name) {
                    Some(v) => feat_values.push(*v as f32),
                    None => {
                        eprintln!("⚠️ [{}] Missing feature '{}', filling with 0.0", sym, name);
                        feat_values.push(0.0);
                    }
                }
            }

            // 📊 Print ordered features
            //println!("📊 [{}] Features for inference ({} total):", sym, feature_names.len());
            for name in feature_names.iter() {
                let val = entry.values.get(name).cloned().unwrap_or(0.0);
                //println!("    {:<25} = {:.6}", name, val);
            }
            //println!("───────────────────────────────");

            // --- 4️⃣ Run ONNX inference safely ---
            let t_infer = Instant::now();

            let tensor = {
                let shape_vec: Vec<usize> = vec![1, feat_values.len()];
                Tensor::from_array((shape_vec, feat_values)).expect("tensor build failed")
            };

            let output_data: Vec<f32> = {
                let mut sess = session.lock().await;
                match sess.run(ort::inputs![tensor]) {
                    Ok(outputs) => {
                        let (_shape, data_ref): (&Shape, &[f32]) =
                            outputs[0].try_extract_tensor::<f32>().expect("extract failed");
                        data_ref.to_vec()
                    }
                    Err(e) => {
                        eprintln!("⚠️ Inference failed for {}: {:?}", sym, e);
                        return;
                    }
                }
            };

            let infer_time = t_infer.elapsed();
            let pred_val = *output_data.first().unwrap_or(&0.0);
            let scaled_pred = pred_val * 10_000.0;

            // --- 5️⃣ Print inference result if significant
            if scaled_pred.abs() > 1.0 {
                println!(
                    "🎯 Inference for {} | side={} | price={:.4} | qty={:.3} → prediction={:.6} | infer_time={:.3}ms",
                    sym,
                    side,
                    price,
                    qty,
                    scaled_pred,
                    infer_time.as_secs_f64() * 1000.0
                );
                println!("───────────────────────────────────────────────");
            }
        } else {
            println!("⚠️ No PriceState yet for {} — skipping feature update", sym);
        }
    }
}

/// Parse Binance bookTicker event
pub fn parse_binance_fut(text: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let t: BinanceFutBookTicker = serde_json::from_str(text).ok()?;
    Some((
        t.symbol,
        t.bid_px.parse().ok()?,
        t.bid_sz.parse().ok()?,
        t.ask_px.parse().ok()?,
        t.ask_sz.parse().ok()?,
        t.event_time,
    ))
}

/// Parse Binance trade event
pub fn parse_binance_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceFutTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse::<f64>().ok()?;
    let qty = t.qty.parse::<f64>().ok()?;
    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

/// Binance bookTicker payload
#[derive(Debug, Deserialize)]
pub struct BinanceFutBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
    #[serde(rename = "E")] pub event_time: u64,
}

/// Binance trade payload
#[derive(Debug, Deserialize)]
pub struct BinanceFutTrade {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "p")] pub price: String,
    #[serde(rename = "q")] pub qty: String,
    #[serde(rename = "m")] pub maker: bool,
    #[serde(rename = "T")] pub trade_time: u64,
}
