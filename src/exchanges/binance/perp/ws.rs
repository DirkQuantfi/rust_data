use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use futures_util::StreamExt;
use chrono::{Utc, DateTime};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use crate::structures::Tick;
use crate::structures::{Strategy, PriceState, parse_binance_fut};
use crate::theo::{update_orders_to_theo, update_theo};
// Declare the prediction module

//use crate::prediction::{TheoEngine};
use std::sync::mpsc::{Sender, Receiver, channel};





/// Spawn Binance Futures WS listeners for all given symbols
pub fn spawn_binance_futures_ws2(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    strat: Arc<Mutex<Strategy>>,
    tx_tick: Sender<Tick>, // send BBO changes to the inference thread
) {
    for symbol in symbols {
        let state = state.clone();
        let strat = strat.clone();
        let tx_tick = tx_tick.clone();
        let sym_copy = symbol.clone();

        tokio::spawn(async move {
            let url = format!("wss://fstream.binance.com/ws/{}@bookTicker", sym_copy.to_lowercase());
            if let Ok((ws_stream, _)) = connect_async(&url).await {
                println!("✅ Connected Futures WS for {}", sym_copy);
                let (_write, mut read) = ws_stream.split();

                while let Some(Ok(WsMessage::Text(text))) = read.next().await {
                    let total_start = Instant::now();

                    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = crate::structures::parse_binance_fut(&text) {
                        let parse_time = total_start.elapsed().as_micros();
                        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                        let net_latency = now_ms as i64 - ts as i64;

                        // --- Update state and check if BBO changed
                        let should_update = {
                            let mut map = state.lock().await;
                            let entry = map.entry(sym.clone()).or_default();
                            entry.push(bid_px, bid_sz, ask_px, ask_sz, ts) // push returns true if BBO changed
                        };

                        if should_update {
                            // --- Send tick to dedicated ONNX inference thread
                            let tick = Tick { sym: sym.clone(), bid: bid_px, bid_sz, ask: ask_px, ask_sz, ts };
                            if tx_tick.send(tick).is_err() {
                                eprintln!("❌ Failed to send tick to engine thread");
                            }

                            // --- Optional: update local theo strategy (no ONNX here)
                            let current_strat = { strat.lock().await.clone() };
                            let _strat_theo = crate::theo::update_theo(current_strat, state.clone()).await;

                            let ts_dt = DateTime::<Utc>::from_timestamp_millis(ts as i64).unwrap();
                            println!(
                                "[{}] [{}] bid={:.4}, ask={:.4} | net_latency={} ms | parse={}µs",
                                ts_dt.format("%Y-%m-%d %H:%M:%S%.3f"), sym, bid_px, ask_px, net_latency, parse_time
                            );
                        }
                    }
                }
            } else {
                eprintln!("❌ Failed to connect Futures WS for {}", sym_copy);
            }
        });
    }
}


/// Spawn Binance Futures WS listeners for all given symbols
pub fn spawn_binance_futures_ws(
    symbols: Vec<String>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
    strat: Arc<Mutex<Strategy>>,
    ws_writer_bv: Arc<Mutex<tokio::sync::mpsc::UnboundedSender<WsMessage>>>,
) {
    for symbol in symbols {
        let state_clone = state.clone();
        let strat_clone = strat.clone();
        let ws_writer_clone = ws_writer_bv.clone();
        let sym_copy = symbol.clone();

        tokio::spawn(async move {
            let url = format!("wss://fstream.binance.com/ws/{}@bookTicker", sym_copy.to_lowercase());

            match connect_async(&url).await {
                Ok((ws_stream, _)) => {
                    println!("✅ Connected Futures WS for {}", sym_copy);
                    let (_write, mut read) = ws_stream.split();

                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(WsMessage::Text(text)) => {
                                let total_start = Instant::now();

                                // --- ⏱ measure parse time
                                let parse_start = Instant::now();
                                if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) = parse_binance_fut(&text) {
                                    let parse_time = parse_start.elapsed().as_micros();

                                    let now_ms = SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap()
                                        .as_millis() as u64;
                                    let net_latency = now_ms as i64 - ts as i64;

                                    // --- 1️⃣ update shared state
                                    let t1 = Instant::now();
                                    {
                                        let mut map = state_clone.lock().await;
                                        let entry = map.entry(format!("Futures-{}", sym)).or_default();
                                        entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);
                                    }
                                    let state_update_time = t1.elapsed().as_micros();

                                    // --- 2️⃣ calculate theo
                                    let t2 = Instant::now();
                                    let current_strat = { strat_clone.lock().await.clone() };
                                    let strat_theo = update_theo(current_strat, state_clone.clone()).await;
                                    let theo_time = t2.elapsed().as_micros();

                                    // --- 3️⃣ update orders
                                    let t3 = Instant::now();
                                    let ws_writer_tx = ws_writer_clone.lock().await;
                                    match update_orders_to_theo(strat_theo, &*ws_writer_tx).await {
                                        Ok(updated_strat) => {
                                            let mut s = strat_clone.lock().await;
                                            *s = updated_strat;

                                            // only log when an order was actually sent successfully
                                            let order_time = t3.elapsed().as_micros();
                                            let total_time = total_start.elapsed().as_micros();

                                            let ts_dt = DateTime::<Utc>::from_timestamp_millis(ts as i64).unwrap();
                                           // println!(
                                           //     "[{}] [{}] bid={:.4}, ask={:.4} | net_latency={} ms | parse={}µs | state={}µs | theo={}µs | orders={}µs | total={}µs",
                                           //     ts_dt.format("%Y-%m-%d %H:%M:%S%.3f"),
                                          //      sym,
                                           //     bid_px,
                                           //     ask_px,
                                           //     net_latency,
                                          //      parse_time,
                                           //     state_update_time,
                                           //     theo_time,
                                           //     order_time,
                                           //     total_time
                                           //);
                                        }
                                        Err(e) => {
                                            eprintln!("⚠️ Failed to update orders: {:?}", e);
                                        }
                                    }
                                }
                            }
                            Ok(_) => {} // ignore non-text frames
                            Err(e) => {
                                eprintln!("❌ WS error on {}: {:?}", sym_copy, e);
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    eprintln!("❌ Failed to connect Futures WS for {}: {:?}", sym_copy, e);
                }
            }
        });
    }
}





