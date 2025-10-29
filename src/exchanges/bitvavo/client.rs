use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use hmac::Hmac;
use hmac::digest::{KeyInit, Update, FixedOutput};
use serde_json::{json, Value};
use sha2::Sha256;
use std::net::ToSocketAddrs;
use std::sync::Arc;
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
use url::Url;
use once_cell::sync::OnceCell;

use crate::structures::Strategy;
use crate::structures::orders::OrderBook;
use crate::exchanges::bitvavo::feed::handle_bitvavo_message;

type HmacSha256 = Hmac<Sha256>;

// ─── Global Singletons ───────────────────────────────────────────────
pub static BITVAVO_CLIENT: OnceCell<Arc<Mutex<BitvavoWebSocketClient>>> = OnceCell::new();
pub static BV_WS_CLIENT: OnceCell<UnboundedSender<String>> = OnceCell::new();

// ─── Client Struct ───────────────────────────────────────────────────
#[derive(Debug)]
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

    // ─── Connect & Authenticate (via SOCKS5 proxy) ────────────────────
    pub async fn connect_and_authenticate(
        &self,
    ) -> Result<WebSocketStream<tokio_native_tls::TlsStream<Socks5Stream<TcpStream>>>> {
        let ws_url = &self.endpoint;
        let url = Url::parse(ws_url)?;
        let proxy_url = std::env::var("BITVAVO_SOCKS5_URL")
            .map_err(|_| anyhow!("Missing BITVAVO_SOCKS5_URL in .env"))?;

        println!("🌐 Connecting to Bitvavo via SOCKS5 proxy...");
        println!("🔌 Proxy: {}", proxy_url);

        // --- SOCKS5 tunnel to ws.bitvavo.com:443 ---
        let proxy_parts = proxy_url.trim_start_matches("socks5h://");
        let proxy_addr = proxy_parts
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| anyhow!("Invalid proxy address"))?;
        let socks_stream = Socks5Stream::connect(proxy_addr, "ws.bitvavo.com:443").await?;
        println!("✅ SOCKS5 tunnel established");

        // --- TLS handshake ---
        let connector = TlsConnector::from(native_tls::TlsConnector::new()?);
        let tls_stream = connector.connect("ws.bitvavo.com", socks_stream).await?;
        println!("🔐 TLS handshake complete");

        // --- WebSocket handshake ---
        let (mut ws_stream, _) = client_async(url.clone(), tls_stream).await?;
        println!("✅ WebSocket handshake successful");

        // --- Authentication ---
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
        while let Some(msg) = ws_stream.next().await {
            match msg {
                Ok(Message::Text(txt)) => {
                    println!("📥 [AUTH REPLY] {}", txt);
                    if txt.contains("\"authenticated\":true") {
                        println!("✅ Authenticated successfully!");
                        break;
                    }
                }
                Ok(other) => println!("📥 [OTHER AUTH MSG] {:?}", other),
                Err(e) => {
                    eprintln!("❌ [AUTH ERROR] {}", e);
                    break;
                }
            }
        }

        Ok(ws_stream)
    }

    // ─── Reconnect Logic ─────────────────────────────────────────────
    pub async fn reconnect(
        &self,
        strat: Arc<Mutex<Strategy>>,
        orders: Arc<Mutex<OrderBook>>,
    ) -> Result<()> {
        eprintln!("♻️  Attempting Bitvavo reconnect...");

        let mut attempt: u32 = 0;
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

                    if BV_WS_CLIENT.set(sender.clone()).is_err() {
                        eprintln!("⚠️  BV_WS_CLIENT already initialized (reused).");
                    } else {
                        println!("✅ BV_WS_CLIENT re-initialized after reconnect");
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
                    continue;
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

    // ─── Sign Request ────────────────────────────────────────────────
    fn create_signature(&self, timestamp: i64) -> String {
        let msg = format!("{}GET/v2/websocket", timestamp);
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC can take key of any size");
        mac.update(msg.as_bytes());
        let result = mac.finalize_fixed();
        hex::encode(result)
    }
}

// ─── Init & Run ─────────────────────────────────────────────────────
pub async fn init_bitvavo_client(
    strat: Arc<Mutex<Strategy>>,
    orders: Arc<Mutex<OrderBook>>,
) -> Result<()> {
    let api_key = std::env::var("BV_KEY")?;
    let api_secret = std::env::var("BV_SECRET")?;

    println!("🔧 Initializing Bitvavo client...");
    let client = Arc::new(Mutex::new(BitvavoWebSocketClient::new(api_key, api_secret)));
    let ws_stream = client.lock().await.connect_and_authenticate().await?;
    let (write, read) = ws_stream.split();

    println!("⚙️  Starting Bitvavo WS loop...");
    let sender = spawn_ws_loop(write, read, strat.clone(), orders.clone(), client.clone());

    if BV_WS_CLIENT.set(sender.clone()).is_err() {
        eprintln!("⚠️ BV_WS_CLIENT already initialized!");
    } else {
        println!("✅ BV_WS_CLIENT global sender ready");
    }

    if BITVAVO_CLIENT.set(client.clone()).is_err() {
        eprintln!("⚠️ BITVAVO_CLIENT already initialized!");
    } else {
        println!("✅ BITVAVO_CLIENT client stored globally");
    }

    println!("🚀 Bitvavo connected & authenticated");
    Ok(())
}

// ─── WS Handler (writer + reader) ───────────────────────────────────
fn spawn_ws_loop(
    mut write: futures_util::stream::SplitSink<
        WebSocketStream<tokio_native_tls::TlsStream<Socks5Stream<TcpStream>>>,
        Message,
    >,
    mut read: futures_util::stream::SplitStream<
        WebSocketStream<tokio_native_tls::TlsStream<Socks5Stream<TcpStream>>>,
    >,
    strat: Arc<Mutex<Strategy>>,
    orders: Arc<Mutex<OrderBook>>,
    client: Arc<Mutex<BitvavoWebSocketClient>>, // ⬅ added
) -> UnboundedSender<String> {
    let (tx, mut rx) = unbounded_channel::<String>();

    tokio::spawn(async move {
        println!("🧵 Bitvavo WS handler started");

        loop {
            tokio::select! {
                Some(in_msg) = read.next() => {
                    match in_msg {
                        Ok(Message::Text(txt)) => {
                            match serde_json::from_str::<Value>(&txt) {
                                Ok(val) => handle_bitvavo_message(val, strat.clone(), orders.clone()).await,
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
                        eprintln!("❌ [WS SEND ERROR] {:?}", e);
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

        // ⬇️ Auto-reconnect
        {
            let client = client.clone();
            let strat = strat.clone();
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
