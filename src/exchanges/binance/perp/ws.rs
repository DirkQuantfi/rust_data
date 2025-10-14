use std::{collections::HashMap, fs, sync::Arc};
use tokio::sync::{mpsc::UnboundedSender, Mutex};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMessage};
use futures_util::StreamExt;
use serde::Deserialize;
use ndarray::Array2;
use futures_util::SinkExt;
use std::time::Instant;
use serde_json::json;
use std::env;
use dotenvy::dotenv;

// ✅ ORT 2.x imports
use ort::tensor::Shape;
use ort::session::Session;
use ort::value::Tensor;
use crate::structures::{PriceState, Strategy, Features, OrderBook, OrderInfo, OrderStatus};

use crate::exchanges::asterdex::rest::AsterRest;

use std::sync::atomic::{AtomicU64, Ordering};


use dashmap::DashMap;
use lazy_static::lazy_static;

// --- Global caches to avoid duplicate printing ---
lazy_static! {
    pub static ref LAST_BOOK_BID: DashMap<String, f64> = DashMap::new();
    pub static ref LAST_BOOK_ASK: DashMap<String, f64> = DashMap::new();
}

static TRADE_COUNT: AtomicU64 = AtomicU64::new(0);

/// Spawns Binance Futures WS listeners:
/// - @bookTicker → updates PriceState
/// - @trade → updates features + runs inference + places Aster REST orders
pub fn spawn_binance_futures_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    strat: Arc<Mutex<Strategy>>,
    features: Arc<Mutex<HashMap<String, Features>>>,
    spans: Vec<usize>,
    orders: Arc<Mutex<OrderBook>>,
) {
    let _ = &strat;

    // ✅ Load environment (.env)
    dotenv().ok();
    let api_key = env::var("ASTER_KEY").expect("❌ Missing ASTER_API_KEY in .env");
    let api_secret = env::var("ASTER_SECRET").expect("❌ Missing ASTER_API_SECRET in .env");

    // ✅ Create shared Aster REST client
    let rest_client = Arc::new(AsterRest::new(&api_key, &api_secret));

    for symbol in symbols {
        let state_clone = state.clone();
        let features_clone = features.clone();
        let spans_clone = spans.clone();
        let sym_upper = symbol.to_uppercase();
        let orders_clone = orders.clone();
        let rest_clone = rest_client.clone();
        let strat_clone = strat.clone();

        // 🧠 Load ONNX model + features
        let model_path = format!("models/lgbm_perp_{}_TRADES.onnx", sym_upper);
        let feature_path = format!("models/lgbm_perp_{}_TRADES_features.json", sym_upper);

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
                                        )
                                        .await;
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

/// Handle Binance bookTicker updates → update shared PriceState
pub async fn handle_bookticker_msg(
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

//// Handle Binance trade → inference → Aster REST order
pub async fn handle_trade_msg(
    text: &str,
    sym: &str,
    state: Arc<Mutex<std::collections::HashMap<String, PriceState>>>,
    features: Arc<Mutex<std::collections::HashMap<String, Features>>>,
    spans: Vec<usize>,
    session: Arc<Mutex<Session>>,
    feature_names: Arc<Vec<String>>,
    orders: Arc<Mutex<OrderBook>>,
    rest_client: Arc<AsterRest>,
    strat: Arc<Mutex<Strategy>>, // ✅ new param
) {
    let t_unpack = Instant::now();

    if let Some((_symbol, price, qty, side, ts)) =
        crate::exchanges::binance::perp::ws::parse_binance_trade(text)
    {
        // 💥 Print trade
        if side == "buy" {
            //println!("💥 [{}] 🟢 trade={} {:.3} @ {:.2} (ts={})", sym, side, qty, price, ts);
        } else {
            //println!("💥 [{}] 🔴 trade={} {:.3} @ {:.2} (ts={})", sym, side, qty, price, ts);
        }

        // --- 1️⃣ Update trade buffer
        {
            let mut map = state.lock().await;
            let entry = map.entry(format!("Futures-{}USDT", sym)).or_default();
            entry.push_trade(price, qty, side.clone(), ts);
        }

        // --- 2️⃣ Snapshot latest book/trade state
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

            let count = TRADE_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
            
            if count < 10_000 {
                if count % 1000 == 0 {
                    println!("⏳ [{}] Processed {} trades — warming up...", sym, count);
                }
                return; // 🚫 skip trading until at least 10,000 trades
            }


            // --- Prepare input tensor from ordered features ---
            let feat_values: Vec<f32> = feature_names
                .iter()
                .map(|name| *entry.values.get(name).unwrap_or(&0.0) as f32)
                .collect();

            let tensor = Tensor::from_array((vec![1, feat_values.len()], feat_values))
                .expect("Failed to build input tensor");

            // --- Inference ---
            let t_infer = Instant::now();
            let output_data: Vec<f32> = {
                let mut sess = session.lock().await;
                let outputs = sess.run(ort::inputs![tensor]).expect("ONNX inference failed");
                let (_shape, data_ref): (&Shape, &[f32]) =
                    outputs[0].try_extract_tensor::<f32>().expect("extract failed");
                data_ref.to_vec()
            };

            let infer_time = t_infer.elapsed();
            let pred_val = *output_data.first().unwrap_or(&0.0);
            let scaled_pred = pred_val * 10_000.0;

            //println!(
            //    "🎯 Inference for {} | side={} | price={:.4} | qty={:.3} → pred={:.4} | infer={:.3}ms | unpack={:.3}ms",
            //    sym,
            //    side,
            //    price,
            //    qty,
            //    scaled_pred,
            //    infer_time.as_secs_f64() * 1000.0,
            //    unpack_time.as_secs_f64() * 1000.0
            //);

           

            // --- 4️⃣ Execute REST order if prediction is strong ---
            if scaled_pred.abs() > 2.5 {
                // 🧮 Calculate open order totals before sending new order
                let (buy_total, sell_total) = calculate_open_orders_amount(orders.clone()).await;

                // ✅ Access strategy snapshot
                let strat_snapshot = {
                    let s = strat.lock().await;
                    s.clone()
                };

                let max_pos = strat_snapshot.max_position;

                // 🧱 Prevent over-leverage per side
                if scaled_pred > 2.0 &&buy_total >= max_pos {
                    println!(
                        "🚫 [{}] Skipping BUY — open BUY total {:.4} exceeds max {:.4},scaled pred{:.3}",
                        sym, buy_total, max_pos,scaled_pred
                    );
                    return;
                }
                if scaled_pred < -2.0 && sell_total >= max_pos {
                    println!(
                        "🚫 [{}] Skipping SELL — open SELL total {:.4} exceeds max {:.4},scaled pred {:.3}",
                        sym, sell_total, max_pos,scaled_pred
                    );
                    return;
                }

                let order_side = if scaled_pred > 0.0 { "BUY" } else { "SELL" };
                let order_qty = 0.002;
                let order_id = format!("{}-{}", sym, ts);

                // ✅ Apply tick-size rounding
                let tick_size = 0.1;
                let order_price = if order_side == "BUY" {
                    (price / tick_size).floor() * tick_size
                } else {
                    (price / tick_size).ceil() * tick_size
                };

                println!(
                    "📤 [{}] Sending {} IOC order: {:.3} @ {:.2}",
                    sym, order_side, order_qty, order_price
                );

                match rest_client
                    .place_order(
                        &format!("{}USDT", sym),
                        order_side,
                        "LIMIT",
                        order_price,
                        order_qty,
                        "IOC",
                    )
                    .await
                {
                    Ok(resp) => {
                        println!("✅ Aster REST Response: {}", resp);

                        // 🗂️ Insert into order book
                        let mut order_map = orders.lock().await;
                        order_map.insert(
                            order_id.clone(),
                            OrderInfo::new(&order_id, sym, order_side, order_price, order_qty),
                        );

                        // 🧮 Recalculate totals after new order
                        drop(order_map);
                        let (buy_total, sell_total) =
                            calculate_open_orders_amount(orders.clone()).await;

                        {
                            let mut s = strat.lock().await;
                            s.buy_orders_total = buy_total;
                            s.sell_orders_total = sell_total;
                        }

                        println!(
                            "📊 [{}] Updated totals → 🟢 BUY={:.4} | 🔴 SELL={:.4}",
                            sym, buy_total, sell_total
                        );
                    }
                    Err(e) => eprintln!("❌ REST order failed for {}: {:?}", sym, e),
                };
            }
        } else {
            println!("⚠️ No PriceState yet for {} — skipping inference", sym);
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
