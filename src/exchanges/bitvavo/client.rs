use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::Sha256;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::{mpsc::{unbounded_channel, UnboundedSender}, Mutex};
use tokio_tungstenite::{
    connect_async,
    tungstenite::protocol::Message,
    MaybeTlsStream,
    WebSocketStream,
};
use url::Url;
use uuid::Uuid;

use once_cell::sync::OnceCell;

use crate::structures::{Strategy};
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

    // ─── Connect & Authenticate ───────────────────────────────────────
    pub async fn connect_and_authenticate(
        &self,
    ) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
        let url = Url::parse(&self.endpoint)?;
        println!("🌐 Connecting to Bitvavo WS at {}...", url);
        let (mut ws_stream, _) = connect_async(url).await?;
        println!("✅ Connected to Bitvavo WS");

        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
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

    // ─── Global Send Helper ───────────────────────────────────────────
    pub async fn send_via_global(&self, msg: String) -> Result<()> {
        if let Some(tx) = BV_WS_CLIENT.get() {
            //println!("📤 [SEND] {}", msg);
            tx.send(msg).map_err(|e| anyhow::anyhow!(e.to_string()))
        } else {
            anyhow::bail!("❌ Global Bitvavo sender missing");
        }
    }

    /// ─── Create Order ────────────────────────────────────────────────
    pub async fn create_order(
        &self,
        market: &str,
        side: &str,
        price: &str,
        amount: &str,
        tif: &str,
        client_order_id: &str,  // ✅ must be provided by caller
    ) -> Result<String> {
        use serde_json::json;
    
        // ✅ Bitvavo WS order format (no local ID generation)
        let msg = json!({
            "action": "privateCreateOrder",
            "market": market,
            "side": side,
            "orderType": "limit",
            "amount": amount,
            "price": price,
            "timeInForce": tif,
            "clientOrderId": client_order_id,
            "operatorId": 1000
        });
    
        println!("🧾 [CREATE ORDER] {} | side={}", client_order_id, side);
        self.send_via_global(msg.to_string()).await?;
        Ok(client_order_id.to_string())
    }
    

    // ─── Update Order ────────────────────────────────────────────────
    pub async fn update_order(
        &self,
        market: &str,
        client_order_id: Option<&str>,
        price: Option<&str>,
        amount: Option<&str>,
        tif: Option<&str>,
    ) -> Result<()> {
        let mut msg = json!({
            "action": "privateUpdateOrder",
            "market": market,
            "operatorId": 1000,
        });

        if let Some(cid) = client_order_id { msg["clientOrderId"] = json!(cid); }
        if let Some(p) = price { msg["price"] = json!(p); }
        if let Some(a) = amount { msg["amount"] = json!(a); }
        if let Some(t) = tif { msg["timeInForce"] = json!(t); }

        //println!("🧾 [UPDATE ORDER] {:?}", msg);
        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }

    // ─── Cancel Order ────────────────────────────────────────────────
    pub async fn cancel_order(&self, market: &str, client_order_id: &str) -> Result<()> {
        let msg = json!({
            "action": "privateCancelOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "operatorId": 1000,
        });
        //println!("🧾 [CANCEL ORDER] {}", client_order_id);
        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }

    // ─── Sign Request ────────────────────────────────────────────────
    fn create_signature(&self, timestamp: i64) -> String {
        let msg = format!("{}GET/v2/websocket", timestamp);
        let mut mac = Hmac::<Sha256>::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC can take key of any size");
        mac.update(msg.as_bytes());
        hex::encode(mac.finalize().into_bytes())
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
    let client = BitvavoWebSocketClient::new(api_key, api_secret);
    let ws_stream = client.connect_and_authenticate().await?;
    let (write, read) = ws_stream.split();

    println!("⚙️  Starting Bitvavo WS loop...");
    let sender = spawn_ws_loop(write, read, strat.clone(), orders.clone());

    if BV_WS_CLIENT.set(sender.clone()).is_err() {
        eprintln!("⚠️ BV_WS_CLIENT already initialized!");
    } else {
        println!("✅ BV_WS_CLIENT global sender ready");
    }

    if BITVAVO_CLIENT.set(Arc::new(Mutex::new(client))).is_err() {
        eprintln!("⚠️ BITVAVO_CLIENT already initialized!");
    } else {
        println!("✅ BITVAVO_CLIENT client stored globally");
    }

    println!("🚀 Bitvavo connected & authenticated");
    Ok(())
}
// ─── WS Handler (writer + reader) ───────────────────────────────────
fn spawn_ws_loop(
    mut write: futures_util::stream::SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    mut read: futures_util::stream::SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    strat: Arc<Mutex<Strategy>>,
    orders: Arc<Mutex<OrderBook>>,
) -> UnboundedSender<String> {
    let (tx, mut rx) = unbounded_channel::<String>();

    tokio::spawn(async move {
        println!("🧵 Bitvavo WS handler started");

        loop {
            tokio::select! {
                // ✅ Incoming WS messages
                Some(in_msg) = read.next() => {
                    match in_msg {
                        Ok(Message::Text(txt)) => {
                            //println!("📨 [RECV] {}", txt);
                            match serde_json::from_str::<Value>(&txt) {
                                Ok(val) => {
                                    // ✅ Updated to pass strategy too
                                    handle_bitvavo_message(val, strat.clone(), orders.clone()).await;
                                }
                                Err(e) => eprintln!("⚠️ [PARSE ERROR] {}", e),
                            }
                        }
                        Ok(Message::Ping(payload)) => {
                            println!("📡 [PING] Received");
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

                // ✅ Outgoing WS messages
                Some(msg) = rx.recv() => {
                    //println!("📤 [SEND LOOP] {}", msg);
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
    });

    tx
}
