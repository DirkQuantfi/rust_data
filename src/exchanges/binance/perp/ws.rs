use std::{collections::HashMap, fs, sync::Arc, time::Instant};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMessage};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use ort::tensor::Shape;
use ort::session::Session;
use ort::value::Tensor;
use chrono::Utc;
use dashmap::DashMap;
use lazy_static::lazy_static;
use std::time::{SystemTime, UNIX_EPOCH,};


use crate::structures::{
    PriceState, Strategy, Features, OrderBook, TheoMap, Theo,
};
use crate::exchanges::asterdex::rest::AsterRest;
use crate::strategy::update_orders;

static TRADE_COUNT: AtomicU64 = AtomicU64::new(0);

/// Global per-symbol pending trade counter
lazy_static! {
    pub static ref TRADE_PENDING: DashMap<String, AtomicU64> = DashMap::new();
}

/// Spawn Binance Futures WebSocket tasks for bookTicker + trade streams.
pub fn spawn_binance_futures_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    strat: Arc<Mutex<Strategy>>,
    features: Arc<Mutex<HashMap<String, Features>>>,
    spans: Vec<usize>,
    orders: Arc<Mutex<OrderBook>>,
    theo_map: TheoMap, // ✅ pass theo map
) {
    let rest_client = Arc::new(AsterRest::new());

    for symbol in symbols {
        let state_clone = state.clone();
        let features_clone = features.clone();
        let spans_clone = spans.clone();
        let sym_upper = symbol.to_uppercase();
        let orders_clone = orders.clone();
        let rest_clone = rest_client.clone();
        let strat_clone = strat.clone();
        let theo_map_outer = theo_map.clone();

        // 🧠 Load ONNX model + feature names
        let model_path = format!("models/lgbm_perp_{}USDT_TRADES.onnx", sym_upper);
        let feature_path = format!("models/lgbm_perp_{}USDT_TRADES_features.json", sym_upper);

        println!("🧠 Loading ONNX model for {} → {}", sym_upper, model_path);

        let session = Session::builder()
            .unwrap()
            .commit_from_file(&model_path)
            .unwrap_or_else(|_| panic!("❌ Failed to load model file: {}", model_path));

        let feature_json = fs::read_to_string(&feature_path)
            .unwrap_or_else(|_| panic!("❌ Missing feature list: {}", feature_path));
        let feature_names: Vec<String> =
            serde_json::from_str(&feature_json).expect("❌ Invalid JSON feature list");

        let session = Arc::new(Mutex::new(session));
        let feature_names = Arc::new(feature_names);

        tokio::spawn(async move {
            let sym_lower = symbol.to_lowercase();
            let streams = vec![
                format!("wss://fstream.binance.com/ws/{}usdt@bookTicker", sym_lower),
                format!("wss://fstream.binance.com/ws/{}usdt@trade", sym_lower),
            ];

            for stream_url in streams {
                let state_inner = state_clone.clone();
                let features_inner = features_clone.clone();
                let spans_inner = spans_clone.clone();
                let session_inner = session.clone();
                let feature_names_inner = feature_names.clone();
                let sym_inner = sym_upper.clone();
                let orders_inner = orders_clone.clone();
                let rest_inner = rest_clone.clone();
                let strat_inner = strat_clone.clone();
                let theo_map_inner = theo_map_outer.clone();

                tokio::spawn(async move {
                    match connect_async(&stream_url).await {
                        Ok((ws_stream, _)) => {
                            println!("✅ Connected Futures WS for {} → {}", sym_inner, stream_url);
                            let (_write, mut read) = ws_stream.split();

                            while let Some(msg) = read.next().await {
                                if let Ok(WsMessage::Text(text)) = msg {
                                    if stream_url.contains("@bookTicker") {
                                        handle_bookticker_msg(&text, state_inner.clone()).await;
                                    } else if stream_url.contains("@trade") {
                                        handle_trade_msg(
                                            &text,
                                            &sym_inner,
                                            state_inner.clone(),
                                            features_inner.clone(),
                                            spans_inner.clone(),
                                            session_inner.clone(),
                                            feature_names_inner.clone(),
                                            orders_inner.clone(),
                                            rest_inner.clone(),
                                            strat_inner.clone(),
                                            theo_map_inner.clone(),
                                        ).await;
                                    }
                                }
                            }
                        }
                        Err(e) => eprintln!("❌ WS connection error for {}: {:?}", sym_inner, e),
                    }
                });
            }
        });
    }
}

/// Handle Binance bookTicker messages — update shared PriceState
pub async fn handle_bookticker_msg(
    text: &str,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) {
    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_fut(text) {
        let mut map = state.lock().await;
        let entry = map.entry(format!("Futures-{}", sym)).or_default();
        entry.push_book(bid_px, bid_sz, ask_px, ask_sz, ts);
    }
}

// Helper for microsecond-precision log timestamps
#[inline(always)]
fn ts_us() -> String {
    let now = Utc::now();
    format!("{}", now.format("%Y-%m-%dT%H:%M:%S%.6f"))
}


/// Handle Binance trade → feature update → ONNX inference → Theo update
pub async fn handle_trade_msg(
    text: &str,
    sym: &str,
    state: Arc<tokio::sync::Mutex<HashMap<String, PriceState>>>,
    features: Arc<tokio::sync::Mutex<HashMap<String, Features>>>,
    spans: Vec<usize>,
    session: Arc<tokio::sync::Mutex<Session>>,
    feature_names: Arc<Vec<String>>,
    orders: Arc<tokio::sync::Mutex<OrderBook>>,
    _rest_client: Arc<AsterRest>,               // not used here
    strat: Arc<tokio::sync::Mutex<Strategy>>,
    theo_map: TheoMap,
) {
    let t_unpack_start = Instant::now();

    if let Some((_symbol, price, qty, side, ts)) = parse_binance_trade(text) {
        // 1) mark trade pending
        let sym_key = format!("Futures-{}USDT", sym);
        let counter = TRADE_PENDING
            .entry(sym_key.clone())
            .or_insert_with(|| AtomicU64::new(0));
        counter.fetch_add(1, Ordering::Relaxed);

        // 2) update trade buffer
        {
            let mut map = state.lock().await;
            let entry = map.entry(sym_key.clone()).or_default();
            entry.push_trade(price, qty, side.clone(), ts);
        }

        // 3) snapshot
        let ps_snapshot = {
            let map = state.lock().await;
            map.get(&sym_key).cloned()
        };

        let unpack_time_ms = t_unpack_start.elapsed().as_micros() as f64 / 1000.0;

        if let Some(ps) = ps_snapshot {
            // 4) feature update
            let t_feat_start = Instant::now();
            let mut feat_map = features.lock().await;
            let entry = feat_map.entry(sym.to_string()).or_default();
            entry.update_after_trade(sym, &ps, &spans, price, qty, &side);
            let feature_update_ms = t_feat_start.elapsed().as_micros() as f64 / 1000.0;

            // mark processed
            let pending_now = counter.fetch_sub(1, Ordering::Relaxed) - 1;

            // per-trade log
            //println!(
            //    "{} 💹 [{}] ts={} | side={} | price={:.4} | qty={:.4} | pending={} | unpack={:.3} ms | feat={:.3} ms",
            //    ts_us(), sym, ts, side, price, qty, pending_now, unpack_time_ms, feature_update_ms
            //);

            // run inference only when queue empty
            if pending_now != 0 {
                return;
            }

            // 5) inference
            let t_infer_start = Instant::now();
            let feat_values: Vec<f32> = feature_names
                .iter()
                .map(|name| *entry.values.get(name).unwrap_or(&0.0) as f32)
                .collect();

            let tensor = Tensor::from_array((vec![1, feat_values.len()], feat_values))
                .expect("Failed to build input tensor");

            let output_data: Vec<f32> = {
                let mut sess = session.lock().await;
                let outputs = sess.run(ort::inputs![tensor]).expect("ONNX inference failed");
                let (_shape, data_ref): (&Shape, &[f32]) =
                    outputs[0].try_extract_tensor::<f32>().expect("Tensor extract failed");
                data_ref.to_vec()
            };

            let infer_time_ms = t_infer_start.elapsed().as_micros() as f64 / 1000.0;

            let local_now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as i128;
            let exchange_latency_ms = (local_now - ts as i128) as f64;

            let pred_val = *output_data.first().unwrap_or(&0.0) as f64;
            let pred_bps = pred_val * 10_000.0;

            // mids
            let mid_usdt = PriceState::get_binance_mid(state.clone(),&format!("Futures-{}USDT", sym)).await;
            let eurusdt = PriceState::get_binance_mid(state.clone(), "Spot-EURUSDT").await;

            // 🧠 ensure FX rate is valid
            if eurusdt <= 0.0 {
            println!("⚠️ [{}] Waiting for valid EURUSDT...", sym);
            return; // skip until we have valid FX rate
            }


            // convert to EUR + apply prediction
            let mid_eur = mid_usdt / eurusdt;
            let fair_value_eur = mid_eur * (1.0 + pred_val);



            // update theo
            if let Some(theo) = theo_map.get(sym) {
                theo.update(fair_value_eur, mid_eur, pred_val);
            } else {
                let new = Arc::new(Theo::new());
                new.update(fair_value_eur, mid_eur, pred_val);
                theo_map.insert(sym.to_string(), new);
            }

            //println!(
            //    "{} ⚡ [{}] inference done | mid(USDT)={:.4} | fx(EURUSDT)={:.5} | mid(EUR)={:.4} | pred={:+.3} bps | fair(EUR)={:.4} | exch→local={:.3} ms | infer={:.3} ms",
            //    ts_us(), sym, mid_usdt, eurusdt, mid_eur, pred_bps, fair_value_eur, exchange_latency_ms, infer_time_ms
            //);

            // 6) trigger Bitvavo order updater (async)
            tokio::spawn({
                let sym_s = sym.to_string();
                let orders_cl = orders.clone();
                let strat_cl = strat.clone();
                let pred_for_update = pred_val;
                let fair_for_update = fair_value_eur;
                let ts_u64 = ts as u64;

                async move {
                    crate::strategy::update_orders(
                        &sym_s,
                        pred_for_update,
                        fair_for_update, // pass fair in EUR for Bitvavo
                        ts_u64,
                        orders_cl,
                        strat_cl,
                        0.01,
                    ).await;
                }
            });
        } else {
            println!("{} ⚠️ [{}] No PriceState yet — skipping inference", ts_us(), sym);
        }
    }
}



/// Parse Binance bookTicker message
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

/// Parse Binance trade message
pub fn parse_binance_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceFutTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse::<f64>().ok()?;
    let qty = t.qty.parse::<f64>().ok()?;
    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

#[derive(Debug, Deserialize)]
pub struct BinanceFutBookTicker {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
    #[serde(rename = "E")] pub event_time: u64,
}

#[derive(Debug, Deserialize)]
pub struct BinanceFutTrade {
    #[serde(rename = "s")] pub symbol: String,
    #[serde(rename = "p")] pub price: String,
    #[serde(rename = "q")] pub qty: String,
    #[serde(rename = "m")] pub maker: bool,
    #[serde(rename = "T")] pub trade_time: u64,
}

pub async fn calculate_open_orders_amount(orders: Arc<Mutex<OrderBook>>) -> (f64, f64) {
    let orders = orders.lock().await;
    let mut buy_total = 0.0;
    let mut sell_total = 0.0;

    for (_id, order) in orders.orders.iter() {
        let size = order.qty;
        match order.side.to_uppercase().as_str() {
            "BUY" => buy_total += size,
            "SELL" => sell_total += size,
            _ => (),
        }
    }

    (buy_total, sell_total)
}
