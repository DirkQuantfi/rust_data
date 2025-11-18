use std::{
    net::TcpStream,
    sync::Arc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH, Instant},
};

use core_affinity::CoreId;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use rustls_native_certs::load_native_certs;
use rustls::crypto::aws_lc_rs::default_provider;

use serde::Deserialize;
use tungstenite::{client, Message};
use tungstenite::client::IntoClientRequest;
use url::Url;

use crate::structures::atomic_price::AtomicPriceState;

//
// ==========================================================================
// DATA STRUCTURES
// ==========================================================================
#[derive(Debug, Deserialize)]
pub struct BinanceTickerSimple {
    #[serde(rename = "b")] pub bid_px: String,
    #[serde(rename = "B")] pub bid_sz: String,
    #[serde(rename = "a")] pub ask_px: String,
    #[serde(rename = "A")] pub ask_sz: String,
    #[serde(rename = "E")] pub event_time: Option<u64>,
    #[serde(rename = "T")] pub trans_time: Option<u64>,
    #[serde(flatten)] pub extra: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct BinanceTickerWrapped {
    pub stream: String,
    pub data: BinanceTickerSimple,
    #[serde(flatten)] pub extra: serde_json::Value,
}

pub fn parse_bookticker(txt: &str) -> Option<(f64, f64, f64, f64, u64)> {
    if let Ok(w) = serde_json::from_str::<BinanceTickerWrapped>(txt) {
        return extract(&w.data);
    }
    if let Ok(s) = serde_json::from_str::<BinanceTickerSimple>(txt) {
        return extract(&s);
    }
    None
}

fn extract(t: &BinanceTickerSimple) -> Option<(f64, f64, f64, f64, u64)> {
    Some((
        t.bid_px.parse().ok()?,
        t.bid_sz.parse().ok()?,
        t.ask_px.parse().ok()?,
        t.ask_sz.parse().ok()?,
        t.event_time.or(t.trans_time).unwrap_or_else(unix_ms),
    ))
}

#[inline]
fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

//
// ==========================================================================
// SPIN-DRAIN TLS BOOKTICKER FEED
// ==========================================================================
pub fn spawn_binance_bookticker_sync_spinning(
    exchange: String,
    symbol: String,
    state: Arc<AtomicPriceState>,
    core: Option<CoreId>,
) {
    thread::spawn(move || {
        if let Some(c) = core {
            core_affinity::set_for_current(c);
            println!("INFO: pinned {} thread to core {}", symbol, c.id);
        }

        let sym_lower = symbol.to_lowercase();

        let ws_url = match exchange.as_str() {
            "binance" =>
                format!("wss://stream.binance.com:9443/ws/{}@bookTicker", sym_lower),

            "binance-futures" =>
                format!("wss://fstream.binance.com/ws/{}@bookTicker", sym_lower),

            other => panic!("Unsupported exchange {}", other),
        };

        let url = Url::parse(&ws_url).unwrap();
        let domain = url.host_str().unwrap().to_string();
        let port = url.port_or_known_default().unwrap();

        // rustls requires &'static str, so we leak the hostname once
        let domain_static: &'static str = Box::leak(domain.into_boxed_str());

        loop {
            //
            // TCP connect
            //
            let tcp = match TcpStream::connect((domain_static, port)) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("TCP connect fail: {:?}", e);
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
            };

            //
            // TLS root store
            //
            let mut roots = RootCertStore::empty();
            for cert in load_native_certs().unwrap() {
                let _ = roots.add(cert);
            }

            //
            // TLS config
            //
            let cfg = Arc::new(
                ClientConfig::builder_with_provider(default_provider().into())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            );

            let server_name = ServerName::try_from(domain_static).unwrap();

            let conn = match ClientConnection::new(cfg, server_name) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("TLS init fail: {:?}", e);
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
            };

            let tls_stream = StreamOwned::new(conn, tcp);

            //
            // WebSocket handshake
            //
            let request = ws_url.clone().into_client_request().unwrap();

            let (mut ws, _) = match client(request, tls_stream) {
                Ok(pair) => pair,
                Err(e) => {
                    eprintln!("WS handshake fail: {:?}", e);
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
            };

            println!("CONNECTED (spin TLS): {}", symbol);

            // Switch underlying TCP into nonblocking mode
            if let StreamOwned { sock, .. } = ws.get_ref() {
                let _ = sock.set_nonblocking(true);
            }

            //
            // MAIN LOOP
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
                        if ioe.kind() == std::io::ErrorKind::WouldBlock => continue,

                    Err(e) => {
                        eprintln!("{} read error: {:?}", symbol, e);
                        break;
                    }
                };

                // Drain to latest
                let mut last = Some(first_msg);

                loop {
                    match ws.read() {
                        Ok(Message::Text(t)) => last = Some(t),
                        Ok(Message::Ping(p)) => {
                            let _ = ws.send(Message::Pong(p));
                        }
                        Ok(_) => continue,

                        Err(tungstenite::Error::Io(ref ioe))
                            if ioe.kind() == std::io::ErrorKind::WouldBlock => break,

                        Err(_) => break,
                    }
                }

                if let Some(txt) = last {
                    let begin = Instant::now();

                    if let Some((bp, bs, ap, az, ts_event)) = parse_bookticker(&txt) {
                        // update state
                        state.update(bp, bs, ap, az, ts_event);

                        // Latency logging
                        //let parse_ns = begin.elapsed().as_nanos();
                        //let now_ms = unix_ms();
                        //let latency_ms =
                        //    if ts_event <= now_ms { now_ms - ts_event } else { 0 };

                        //println!(
                        //    "parse_ns={}  latency_ms={}  len={}",
                        //    parse_ns,
                        //    latency_ms,
                        //    txt.len()
                        //);
                    }
                }
            }

            eprintln!("{} reconnecting…", symbol);
            thread::sleep(Duration::from_millis(200));
        }
    });
}
