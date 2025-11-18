use std::{
    fs,
    net::TcpStream,
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use chrono::Local;
use core_affinity::CoreId;

use crossbeam::channel::{bounded, Receiver, Sender};

use onnxruntime::environment::Environment;
use onnxruntime::GraphOptimizationLevel;
use onnxruntime::tensor::OrtOwnedTensor;
use ndarray::Array;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use rustls::crypto::aws_lc_rs::default_provider;
use rustls_native_certs::load_native_certs;

use tungstenite::{Message, client};
use tungstenite::client::IntoClientRequest;

use url::Url;

use crate::logger::logger::{LogLine, spawn_async_logger};
use crate::structures::{AtomicPriceState, AtomicFeatures};

//
// ---------------------------------------------------------------------------
// Timestamp helpers
// ---------------------------------------------------------------------------
#[inline(always)]
fn ts_now_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros()
}

#[inline(always)]
fn ts_wallclock() -> String {
    let now = Local::now();
    format!("{}", now.format("%H:%M:%S%.6f"))
}

//
// ---------------------------------------------------------------------------
// Trade message for inference
// ---------------------------------------------------------------------------
#[derive(Clone)]
pub struct InferMsg {
    pub sym: String,
    pub feat: Vec<f32>,
    pub recv_us: u128,
}

//
// ---------------------------------------------------------------------------
// Binance Trade JSON
// ---------------------------------------------------------------------------
#[derive(Debug, serde::Deserialize)]
struct BinanceTrade {
    #[serde(rename = "s")] symbol: String,
    #[serde(rename = "p")] price: String,
    #[serde(rename = "q")] qty: String,
    #[serde(rename = "m")] maker: bool,
    #[serde(rename = "T")] trade_time: u64,
}

fn parse_trade(text: &str) -> Option<(String, f64, f64, String, u64)> {
    let t: BinanceTrade = serde_json::from_str(text).ok()?;
    let price = t.price.parse().ok()?;
    let qty = t.qty.parse().ok()?;

    let side = if t.maker { "sell" } else { "buy" }.to_string();
    Some((t.symbol, price, qty, side, t.trade_time))
}

//
// ===========================================================================
// FAST LOGGER SEND (CSV formatter only)
// ===========================================================================
#[inline(always)]
fn send_trade_log(
    logger: &Sender<LogLine>,
    now: &str,
    source: &str,
    sym: &str,
    price: f64,
    qty: f64,
    side: &str,
    spot: &AtomicPriceState,
    perp: &AtomicPriceState,
    fx: &AtomicPriceState,
    bv: &AtomicPriceState,
) {
    let (s_bid, s_bsz, s_ask, s_asz, s_ts) = spot.snapshot();
    let (p_bid, p_bsz, p_ask, p_asz, p_ts) = perp.snapshot();
    let (f_bid, f_bsz, f_ask, f_asz, f_ts) = fx.snapshot();
    let (b_bid, b_bsz, b_ask, b_asz, b_ts) = bv.snapshot();

    let line = format!(
        "{now},{source},{sym},{price},{qty},{side},\
         {s_bid},{s_bsz},{s_ask},{s_asz},{s_ts},\
         {p_bid},{p_bsz},{p_ask},{p_asz},{p_ts},\
         {f_bid},{f_bsz},{f_ask},{f_asz},{f_ts},\
         {b_bid},{b_bsz},{b_ask},{b_asz},{b_ts}\n"
    );

    let _ = logger.send(LogLine(line));
}

//
// ===========================================================================
// SPIN-DRAIN TLS WEBSOCKET (Spot or Fut)
// ===========================================================================
fn run_trade_ws_spin_tls(
    ws_url: &str,
    tag: &str,
    sym_key_for_features: &str,
    feature_file: &str,
    features: Arc<AtomicFeatures>,
    spot_state: Arc<AtomicPriceState>,
    perp_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    tx: Sender<InferMsg>,
    logger: Sender<LogLine>,
    source: &'static str,
) {
    //
    // Load feature list
    //
    let feature_json = fs::read_to_string(feature_file)
        .unwrap_or_else(|_| panic!("Missing feature file: {}", feature_file));
    let feature_names: Vec<String> =
        serde_json::from_str(&feature_json).expect("Invalid JSON feature list");
    let mut feat_buffer = vec![0f32; feature_names.len()];

    //
    // Parse URL
    //
    let url = Url::parse(ws_url).unwrap();
    let domain = url.host_str().unwrap().to_string();
    let port = url.port_or_known_default().unwrap();
    let domain_static: &'static str = Box::leak(domain.into_boxed_str());

    let mut backoff_ms = 200u64;

    loop {
        println!("🌐 [{}] Connecting (spin TLS) → {}", tag, ws_url);

        //
        // 1) TCP CONNECT
        //
        let tcp = match TcpStream::connect((domain_static, port)) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("❌ [{}] TCP fail: {:?} — retry {}ms", tag, e, backoff_ms);
                thread::sleep(Duration::from_millis(backoff_ms));
                backoff_ms = (backoff_ms * 2).min(3000);
                continue;
            }
        };

        //
        // 2) TLS ROOT CERTS
        //
        let mut roots = RootCertStore::empty();
        for cert in load_native_certs().unwrap() {
            let _ = roots.add(cert);
        }

        //
        // 3) TLS CONFIG
        //
        let cfg = Arc::new(
            ClientConfig::builder_with_provider(default_provider().into())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );

        let server_name = ServerName::try_from(domain_static).unwrap();
        let conn = ClientConnection::new(cfg, server_name).unwrap();
        let tls_stream = StreamOwned::new(conn, tcp);

        //
        // 4) WS HANDSHAKE
        //
        let req = ws_url.to_string().into_client_request().unwrap();
        let (mut ws, _resp) = match client(req, tls_stream) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("❌ [{}] WS handshake fail: {:?}", tag, e);
                thread::sleep(Duration::from_millis(200));
                continue;
            }
        };

        println!("✅ [{}] Connected", tag);
        backoff_ms = 200;

        //
        // 5) SET NONBLOCKING
        //
        if let StreamOwned { sock, .. } = ws.get_ref() {
            sock.set_nonblocking(true).ok();
        }

        //
        // 6) SPIN-DRAIN LOOP
        //
        loop {
            let first_msg = match ws.read() {
                Ok(Message::Text(t)) => t,
                Ok(Message::Ping(p)) => {
                    let _ = ws.send(Message::Pong(p));
                    continue;
                }
                Ok(_) => continue,
                Err(tungstenite::Error::Io(ref ioe))
                    if ioe.kind() == std::io::ErrorKind::WouldBlock =>
                {
                    continue;
                }
                Err(e) => {
                    eprintln!("⚠️ [{}] read error: {:?}", tag, e);
                    break;
                }
            };

            let mut last = Some(first_msg);

            //
            // DRAIN BUFFER
            //
            loop {
                match ws.read() {
                    Ok(Message::Text(t)) => { last = Some(t); continue; }
                    Ok(Message::Ping(p)) => { let _ = ws.send(Message::Pong(p)); continue; }
                    Ok(_) => continue,
                    Err(tungstenite::Error::Io(ref ioe))
                        if ioe.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(_) => break,
                }
            }

            if let Some(txt) = last {
                let recv_us = ts_now_us();

                if let Some((sym, price, qty, side, _ts)) = parse_trade(&txt) {
                    //
                    // 🔥 Write log line (ASYNC, safe, fast)
                    //
                    let now = ts_wallclock();
                    send_trade_log(
                        &logger,
                        &now,
                        source,
                        &sym,
                        price,
                        qty,
                        &side,
                        &spot_state,
                        &perp_state,
                        &fx_state,
                        &bv_state,
                    );

                    //
                    // UPDATE FEATURE STATE
                    //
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

                    //
                    // BUILD ONNX FEATURE BUFFER
                    //
                    features.fill_feature_buffer(&feature_names, &mut feat_buffer);

                    //
                    // SEND TO INFERENCE THREAD
                    //
                    let _ = tx.send(InferMsg { sym: sym_key_for_features.to_string(), feat: feat_buffer.clone(), recv_us });
                }
            }
        }

        eprintln!("⚠️ [{}] reconnecting…", tag);
        thread::sleep(Duration::from_millis(200));
    }
}

//
// ===========================================================================
// INFERENCE THREAD
// ===========================================================================
fn run_inference_loop(
    symbol: &str,
    rx: Receiver<InferMsg>,
    bv_state: Arc<AtomicPriceState>,
    spot_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    model_path: &str,
) {
    let model_path_static: &'static str =
        Box::leak(model_path.to_string().into_boxed_str());

    let environment: &'static Environment = Box::leak(Box::new(
        Environment::builder().with_name("infer-env").build().unwrap(),
    ));

    let mut session = environment
        .new_session_builder()
        .unwrap()
        .with_optimization_level(GraphOptimizationLevel::Basic)
        .unwrap()
        .with_model_from_file(model_path_static)
        .unwrap();

    let tag = symbol.to_uppercase();
    println!("🧠 [{}] inference ready", tag);

    loop {
        let first = match rx.recv() {
            Ok(v) => v,
            Err(_) => {
                eprintln!("⚠️ [{}] infer channel closed", tag);
                return;
            }
        };

        let mut latest = first;
        while let Ok(next) = rx.try_recv() { latest = next; }

        let InferMsg { sym, feat, recv_us } = latest;

        //
        // RUN INFERENCE
        //
        let t0 = Instant::now();
        let input = Array::from_shape_vec((1, feat.len()), feat).unwrap();
        let preds: Vec<OrtOwnedTensor<f32, _>> = session.run(vec![input]).unwrap();
        let pred = preds[0].as_slice().unwrap()[0] as f64;
        let infer_ms = t0.elapsed().as_micros() as f64 / 1000.0;

        //
        // LATENCY
        //
        let done_us = ts_now_us();
        let latency_us =
            done_us.saturating_sub(recv_us);

        let now_str = ts_wallclock();

        let mid_spot = spot_state.mid();
        let mid_fx = fx_state.mid();
        let mid = mid_spot / mid_fx;

        println!(
            "📈 [{}][{}] | pred={:.6} | infer={:.3} ms | latency={}µs | mid={:.2}",
            now_str, sym, pred, infer_ms, latency_us, mid
        );
    }
}

//
// ===========================================================================
// PUBLIC API — 3 threads + logger
// ===========================================================================
pub fn spawn_binance_spot_and_fut_sync(
    symbol: String,
    spot_state: Arc<AtomicPriceState>,
    fx_state: Arc<AtomicPriceState>,
    perp_state: Arc<AtomicPriceState>,
    bv_state: Arc<AtomicPriceState>,
    spans: Vec<usize>,
    ws_core: CoreId,
    infer_core: CoreId,
    logger: Sender<LogLine>,   // ← incoming logger sender
) {
    let (tx, rx) = bounded(4096);

    let features = Arc::new(AtomicFeatures::default());
    let sym_lower = symbol.to_lowercase();
    let sym_lower_usdt = format!("{}usdt", sym_lower);

    features.initialize_features_for_symbol(&sym_lower_usdt, &spans);

    let fx_for_spot  = fx_state.clone();
    let fx_for_fut   = fx_state.clone();
    let fx_for_infer = fx_state.clone();

    let bv_for_spot  = bv_state.clone();
    let bv_for_fut   = bv_state.clone();
    let bv_for_infer = bv_state.clone();

    let spot_for_spot = spot_state.clone();
    let spot_for_fut  = spot_state.clone();
    let spot_for_inf  = spot_state.clone();

    let perp_for_spot = perp_state.clone();
    let perp_for_fut  = perp_state.clone();
    let perp_for_inf  = perp_state.clone();

    let url_spot = format!("wss://stream.binance.com:9443/ws/{}@trade", sym_lower_usdt);
    let url_fut  = format!("wss://fstream.binance.com/ws/{}@trade", sym_lower_usdt);

    let feat_file = format!("models/lgbm_{}_spot_trades_features3.json", sym_lower_usdt);

    //
    // THREAD 1: SPOT
    //
    {
        let tag = format!("{}[SPOT]", symbol.to_uppercase());
        let features = features.clone();
        let spans = spans.clone();
        let tx_spot = tx.clone();
        let key = sym_lower_usdt.clone();
        let url = url_spot.clone();
        let file = feat_file.clone();
        let log_tx = logger.clone();

        thread::spawn(move || {
            core_affinity::set_for_current(ws_core);
            run_trade_ws_spin_tls(
                &url,
                &tag,
                &key,
                &file,
                features,
                spot_for_spot,
                perp_for_spot,
                fx_for_spot,
                bv_for_spot,
                spans,
                tx_spot,
                log_tx,
                "spot",
            );
        });
    }

    //
    // THREAD 2: FUTURES
    //
    {
        let tag = format!("{}[FUT]", symbol.to_uppercase());
        let features = features.clone();
        let spans = spans.clone();
        let tx_fut = tx.clone();
        let key = sym_lower_usdt.clone();
        let url = url_fut.clone();
        let file = feat_file.clone();
        let log_tx = logger.clone();

        thread::spawn(move || {
            core_affinity::set_for_current(ws_core);
            run_trade_ws_spin_tls(
                &url,
                &tag,
                &key,
                &file,
                features,
                spot_for_fut,
                perp_for_fut,
                fx_for_fut,
                bv_for_fut,
                spans,
                tx_fut,
                log_tx,
                "fut",
            );
        });
    }

    //
    // THREAD 3: INFERENCE
    //
    {
        let key = symbol.clone();
        let file = format!("models/lgbm_{}usdt_spot_trades3.onnx", symbol.to_lowercase());

        thread::spawn(move || {
            core_affinity::set_for_current(infer_core);
            run_inference_loop(
                &key,
                rx,
                bv_for_infer,
                spot_for_inf,
                fx_for_infer,
                &file,
            );
        });
    }

    println!("🚀 Spawned Binance Spot+Fut WS + inference + async logger for {}", symbol.to_uppercase());
}
