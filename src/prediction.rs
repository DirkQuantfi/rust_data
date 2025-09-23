use futures_util::StreamExt;
use onnxruntime::tensor::OrtOwnedTensor;
use parking_lot::RwLock;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use url::Url;
use onnxruntime::session::Session;
use crate::structures::PriceState;



/// Store derived features
#[derive(Default, Debug)]
pub struct FeatureState {
    pub values: HashMap<String, f64>,
    pub mid_price_ema: HashMap<String, HashMap<usize, f64>>, // keep EMA memory per UL
}

/// Update features for a given underlying
pub fn update_features(
    ul: &str,
    state: &PriceState,
    ema_windows: &[usize],
    features: &mut FeatureState,
) {
    if let Some((bid, bid_sz, ask, ask_sz, _ts)) = state.last() {
        let mid = (bid + ask) / 2.0;
        let ema_map = features.mid_price_ema.entry(ul.to_string()).or_default();

        // Update EMAs → compute returns
        for &w in ema_windows {
            let alpha = 2.0 / (w as f64 + 1.0);
            let prev = *ema_map.get(&w).unwrap_or(&mid);
            let new_ema = alpha * mid + (1.0 - alpha) * prev;
            ema_map.insert(w, new_ema);

            // simple return
            let ret = if prev != 0.0 { (new_ema - prev) / prev } else { 0.0 };
            features
                .values
                .insert(format!("ret_perp_{}_B{}", ul, w), ret);
        }

        features.values.insert(format!("spread_perp_{}", ul), ask - bid);
        features.values.insert(
            format!("Imbalance_perp_{}", ul),
            (bid_sz - ask_sz) / (bid_sz + ask_sz + 1e-12),
        );
        features.values.insert(format!("bv1_perp_{}", ul), *bid_sz);
        features.values.insert(format!("av1_perp_{}", ul), *ask_sz);
    }
}

/// Parse Binance futures bookTicker event
pub fn parse_binance_fut(txt: &str) -> Option<(String, f64, f64, f64, f64, u64)> {
    let v: Value = serde_json::from_str(txt).ok()?;
    let data = v.get("data")?;

    Some((
        data.get("s")?.as_str()?.to_string(),
        data.get("b")?.as_str()?.parse().ok()?,
        data.get("B")?.as_str()?.parse().ok()?,
        data.get("a")?.as_str()?.parse().ok()?,
        data.get("A")?.as_str()?.parse().ok()?,
        data.get("E")?.as_u64()?,
    ))
}

/// Extract unique underlyings from feature list
pub fn extract_uls_from_features(feature_list: &[String]) -> Vec<String> {
    let mut uls = HashSet::new();
    for f in feature_list {
        if let Some(ul) = f.split('_').last() {
            uls.insert(ul.to_string());
        }
    }
    let mut uls_vec: Vec<String> = uls.into_iter().collect();
    uls_vec.sort_unstable();
    uls_vec
}

/// Spawn Binance Futures WS loop (multi-stream) and run inference
pub async fn spawn_binance_futures_ws_inference<'a>(
    uls: Vec<String>,
    feature_list: Vec<String>,
    price_states: Arc<RwLock<HashMap<String, PriceState>>>,
    features: Arc<RwLock<FeatureState>>,
    ema_windows: Vec<usize>,
    mut session: Session<'a>,
) -> anyhow::Result<()> {
    let streams: Vec<String> = uls
        .iter()
        .map(|s| format!("{}@bookTicker", s.to_lowercase()))
        .collect();
    let url = Url::parse(&format!(
        "wss://fstream.binance.com/stream?streams={}",
        streams.join("/")
    ))?;
    let (ws_stream, _) = connect_async(url).await?;
    let (_write, mut read) = ws_stream.split();

    println!("✅ Connected to Binance Futures WS");

    while let Some(msg) = read.next().await {
        if let Ok(Message::Text(txt)) = msg {
            if let Some((sym, bid, bv1, ask, av1, ts)) = parse_binance_fut(&txt) {
                let mut ps_map = price_states.write();
                let state = ps_map.entry(sym.clone()).or_insert_with(PriceState::default);

                if state.push(bid, bv1, ask, av1, ts) {
                    let mut feat = features.write();
                    let start = Instant::now();

                    for ul in &uls {
                        if let Some(state) = ps_map.get(ul) {
                            update_features(ul, state, &ema_windows, &mut feat);
                        }
                    }

                    // Print raw feature map
                    println!("FEATURE MAP: {:?}", feat.values);

                    // Build input
                    let input_values: Vec<f32> = feature_list
                        .iter()
                        .map(|f| *feat.values.get(f).unwrap_or(&0.0) as f32)
                        .collect();

                    // Print ordered features
                    println!("ORDERED FEATURES:");
                    for (name, val) in feature_list.iter().zip(&input_values) {
                        println!("  {:<30} => {}", name, val);
                    }

                    // Run ONNX
                    let input_array =
                        ndarray::Array::from_shape_vec((1, input_values.len()), input_values)?;
                    let outputs: Vec<OrtOwnedTensor<f32, _>> =
                        session.run(vec![input_array.into()])?;
                    let slice = outputs[0].as_slice().unwrap();
                    println!("Predicted: {:?}", slice);

                    println!(
                        "Feature update + inference took: {} μs",
                        start.elapsed().as_micros()
                    );
                }
            }
        }
    }

    Ok(())
}
