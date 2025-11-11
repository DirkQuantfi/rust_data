use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use hmac::digest::{FixedOutput, KeyInit, Update};
use hmac::Hmac;
use serde_json::{json, Value};
use sha2::Sha256;
use std::net::ToSocketAddrs;
use std::sync::{Arc, RwLock}; // CHG: add RwLock
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedSender},
    Mutex,
};
use tokio_native_tls::TlsConnector;
use tokio_socks::tcp::Socks5Stream;
use tokio_tungstenite::{
    client_async,
    tungstenite::protocol::Message,
    WebSocketStream,
};
use tokio_native_tls::TlsStream;
use url::Url;
use once_cell::sync::OnceCell;
use chrono::Utc;

use crate::structures::AtomicStrategy;
use crate::structures::orders::OrderBook;
use crate::exchanges::bitvavo::feed::handle_bitvavo_message;

type HmacSha256 = Hmac<Sha256>;

// ─── Global Singletons ───────────────────────────────────────────────
pub static BITVAVO_CLIENT: OnceCell<Arc<Mutex<BitvavoWebSocketClient>>> = OnceCell::new();
// CHG: wrap sender so we can safely replace it on reconnect
pub static BV_WS_CLIENT: OnceCell<RwLock<Option<UnboundedSender<String>>>> = OnceCell::new();

// One-time init guard + reconnect cooldown
static BITVAVO_INIT_DONE:  AtomicBool = AtomicBool::new(false);
static LAST_RECONNECT_TS:  AtomicU64  = AtomicU64::new(0);

// ─── Init & Run ─────────────────────────────────────────────────────
pub async fn init_bitvavo_client(
    strat: Arc<AtomicStrategy>,
    orders: Arc<OrderBook>,
) -> Result<()> {
    if BITVAVO_INIT_DONE.swap(true, Ordering::SeqCst) {
        println!("⚠️ Bitvavo client already initialized; skipping.");
        return Ok(());
    }

    let api_key = std::env::var("BV_KEY")?;
    let api_secret = std::env::var("BV_SECRET")?;

    println!("🔧 Initializing Bitvavo client...");
    let client = Arc::new(Mutex::new(BitvavoWebSocketClient::new(api_key, api_secret)));
    let mut ws_stream = client.lock().await.connect_and_authenticate().await?;

    let (write, read) = ws_stream.split();
    println!("⚙️ Starting Bitvavo WS loop...");
    let sender = spawn_ws_loop(write, read, strat.clone(), orders.clone(), client.clone());

    // CHG: initialize or update the global sender safely
    if let Some(lock) = BV_WS_CLIENT.get() {
        let mut guard = lock.write().unwrap();
        *guard = Some(sender.clone());
        println!("♻️ Updated BV_WS_CLIENT sender (init)");
    } else {
        BV_WS_CLIENT.set(RwLock::new(Some(sender.clone()))).ok();
        println!("✅ BV_WS_CLIENT global sender initialized");
    }

    if BITVAVO_CLIENT.set(client.clone()).is_err() {
        eprintln!("⚠️ BITVAVO_CLIENT already initialized!");
    } else {
        println!("✅ BITVAVO_CLIENT stored globally");
    }

    Ok(())
}

// ─── WS Handler ─────────────────────────────────────────────────────
fn spawn_ws_loop(
    mut write: futures_util::stream::SplitSink<
        WebSocketStream<TlsStream<Socks5Stream<TcpStream>>>,
        Message,
    >,
    mut read: futures_util::stream::SplitStream<
        WebSocketStream<TlsStream<Socks5Stream<TcpStream>>>,
    >,
    strat: Arc<AtomicStrategy>,
    orders: Arc<OrderBook>,
    client: Arc<Mutex<BitvavoWebSocketClient>>,
) -> UnboundedSender<String> {
    let (tx, mut rx) = unbounded_channel::<String>();

    tokio::spawn(async move {
        println!("🧵 Bitvavo WS handler started");

        loop {
            tokio::select! {
                Some(in_msg) = read.next() => {
                    match in_msg {
                        Ok(Message::Text(txt)) => {
                            // println!("[{}] 📩 RAW → {}", Utc::now().format("%H:%M:%S%.3f"), txt);
                            match serde_json::from_str::<Value>(&txt) {
                                Ok(val) => handle_bitvavo_message(val, &strat, &orders),
                                Err(e) => eprintln!("⚠️ [PARSE ERROR] {}", e),
                            }
                        }
                        Ok(Message::Ping(payload)) => {
                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                eprintln!("❌ [PING ERROR] {}", e);
                            }
                        }
                        Ok(Message::Close(reason)) => {
                            eprintln!("⚠️ [WS CLOSED] {:?}", reason);
                            break;
                        }
                        Err(e) => {
                            eprintln!("❌ [WS READ ERROR] {:?}", e);
                            break;
                        }
                        _ => {}
                    }
                }

                Some(msg) = rx.recv() => {
                    if let Err(e) = write.send(Message::Text(msg)).await {
                        eprintln!("❌ [WS SEND ERROR] {:?} — closing loop", e);
                        break;
                    }
                }

                else => {
                    eprintln!("⚠️ Bitvavo WS loop exiting (no active branches)");
                    break;
                }
            }
        }

        println!("🛑 Bitvavo WS handler stopped");

        // CHG: mark sender as inactive so callers won’t try to send into a closed channel
        if let Some(lock) = BV_WS_CLIENT.get() {
            let mut guard = lock.write().unwrap();
            *guard = None;
            eprintln!("🔒 BV_WS_CLIENT sender cleared (None)");
        }

        if can_reconnect() {
            let client = client.clone();
            let strat  = strat.clone();
            let orders = orders.clone();
            tokio::spawn(async move {
                eprintln!("🔄 Attempting Bitvavo auto-reconnect...");
                if let Err(e) = client.lock().await.reconnect(strat, orders).await {
                    eprintln!("❌ Auto-reconnect failed: {}", e);
                }
            });
        }
    });

    tx
}

fn can_reconnect() -> bool {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let last = LAST_RECONNECT_TS.load(Ordering::Relaxed);
    if now.saturating_sub(last) < 10 {
        eprintln!("⚠️ Skipping reconnect — cooldown active");
        return false;
    }
    LAST_RECONNECT_TS.store(now, Ordering::Relaxed);
    true
}

// ─── Client Struct ───────────────────────────────────────────────────
#[derive(Debug, Clone)]
pub struct BitvavoWebSocketClient {
    pub api_key: String,
    pub api_secret: String,
    pub access_window: i64,
    pub endpoint: String,
}

// ─── Implementation ─────────────────────────────────────────────────
impl BitvavoWebSocketClient {
    pub fn new(api_key: String, api_secret: String) -> Self {
        Self {
            api_key,
            api_secret,
            access_window: 10_000,
            endpoint: "wss://ws.bitvavo.com/v2/".to_string(),
        }
    }

    pub async fn connect_and_authenticate(
        &self,
    ) -> Result<WebSocketStream<TlsStream<Socks5Stream<TcpStream>>>> {
        let url = Url::parse(&self.endpoint)?;
        let proxy_url = std::env::var("BITVAVO_SOCKS5_URL")
            .map_err(|_| anyhow!("Missing BITVAVO_SOCKS5_URL in .env"))?;

        println!("🌐 Connecting to Bitvavo via SOCKS5 proxy...");
        println!("🔌 Proxy: {}", proxy_url);

        // SOCKS5 tunnel to ws.bitvavo.com:443
        let proxy_parts = proxy_url.trim_start_matches("socks5h://");
        let proxy_addr = proxy_parts
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| anyhow!("Invalid proxy address"))?;

        let socks_stream = Socks5Stream::connect(proxy_addr, "ws.bitvavo.com:443").await?;
        println!("✅ SOCKS5 tunnel established");

        // TLS handshake
        let connector = TlsConnector::from(native_tls::TlsConnector::new()?);
        let tls_stream = connector.connect("ws.bitvavo.com", socks_stream).await?;
        println!("🔐 TLS handshake complete");

        // WebSocket handshake
        let (mut ws_stream, _) = client_async(url.clone(), tls_stream).await?;
        println!("✅ WebSocket handshake successful");

        // Authentication
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis() as i64;
        let signature = self.create_signature(timestamp);

        let auth_msg = json!({
            "action": "authenticate",
            "key": self.api_key,
            "signature": signature,
            "timestamp": timestamp,
            "window": self.access_window,
        });

        println!("🔐 Sending authentication message...");
        ws_stream.send(Message::Text(auth_msg.to_string())).await?;

        println!("⏳ Waiting for authentication confirmation...");
        let mut authenticated = false;

        while let Some(msg) = ws_stream.next().await {
            match msg {
                Ok(Message::Text(txt)) => {
                    println!("📥 [AUTH REPLY] {}", txt);
                    if txt.contains("\"authenticated\":true") {
                        println!("✅ Authenticated successfully!");
                        authenticated = true;
                        break;
                    }
                }
                Ok(Message::Ping(_)) => {
                    ws_stream.send(Message::Pong(vec![])).await?;
                }
                Ok(other) => println!("📥 [OTHER AUTH MSG] {:?}", other),
                Err(e) => {
                    eprintln!("❌ [AUTH ERROR] {}", e);
                    break;
                }
            }
        }

        if !authenticated {
            return Err(anyhow!("❌ Authentication failed or timed out"));
        }

        // Subscribe to private channels (Bitvavo requires `markets` for these)
        let market = std::env::var("BV_MARKET").unwrap_or_else(|_| "ETH-EUR".to_string());
        let sub_msg = json!({
            "action": "subscribe",
            "channels": [
                { "name": "account", "markets": [market] }
            ]
        });

        println!("📡 Subscribing to Bitvavo private channels for {market}...");
        ws_stream.send(Message::Text(sub_msg.to_string())).await?;
        println!("✅ Subscribed to private channels (account, orders, fills)");

        Ok(ws_stream)
    }

    // ─── Reconnect Logic ─────────────────────────────────────────────
    pub async fn reconnect(
        &self,
        strat: Arc<AtomicStrategy>,
        orders: Arc<OrderBook>,
    ) -> Result<()> {
        if !can_reconnect() {
            return Ok(());
        }

        eprintln!("♻️ Attempting Bitvavo reconnect...");
        let mut attempt = 0;

        loop {
            attempt += 1;
            match self.connect_and_authenticate().await {
                Ok(ws_stream) => {
                    let (write, read) = ws_stream.split();
                    let sender = spawn_ws_loop(
                        write,
                        read,
                        strat.clone(),
                        orders.clone(),
                        Arc::new(Mutex::new(self.clone_for_reconnect())),
                    );

                    // CHG: safely update/replace the global sender
                    if let Some(lock) = BV_WS_CLIENT.get() {
                        let mut guard = lock.write().unwrap();
                        *guard = Some(sender.clone());
                        println!("✅ BV_WS_CLIENT sender updated after reconnect");
                    } else {
                        BV_WS_CLIENT.set(RwLock::new(Some(sender.clone()))).ok();
                        println!("✅ BV_WS_CLIENT initialized after reconnect");
                    }

                    println!("✅ Bitvavo reconnected and authenticated!");
                    return Ok(());
                }
                Err(e) => {
                    eprintln!(
                        "❌ Reconnect attempt {} failed: {} — retrying in 3s...",
                        attempt, e
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
            }
        }
    }

    fn clone_for_reconnect(&self) -> Self {
        Self {
            api_key: self.api_key.clone(),
            api_secret: self.api_secret.clone(),
            access_window: self.access_window,
            endpoint: self.endpoint.clone(),
        }
    }

    // ─── Signature Helper ────────────────────────────────────────────
    fn create_signature(&self, timestamp: i64) -> String {
        let msg = format!("{}GET/v2/websocket", timestamp);
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC key init");
        mac.update(msg.as_bytes());
        let result = mac.finalize_fixed();
        hex::encode(result)
    }
}
