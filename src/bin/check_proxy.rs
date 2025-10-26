use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::net::ToSocketAddrs;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_native_tls::TlsConnector;
use tokio_socks::tcp::Socks5Stream;
use tokio_tungstenite::{
    client_async,
    tungstenite::protocol::Message,
    WebSocketStream,
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use url::Url;
use dotenvy::dotenv;

// Alias for HMAC-SHA256
type HmacSha256 = Hmac<Sha256>;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    println!("🧩 Loaded .env configuration");

    // --- Load from .env ---
    let ws_url = "wss://ws.bitvavo.com/v2/";
    let proxy_url = std::env::var("BITVAVO_SOCKS5_URL")
        .expect("Missing BITVAVO_SOCKS5_URL in .env");
    let api_key = std::env::var("BV_KEY").expect("Missing BV_KEY in .env");
    let api_secret = std::env::var("BV_SECRET").expect("Missing BV_SECRET in .env");

    let url = Url::parse(ws_url)?;

    println!("🌐 Connecting to Bitvavo via SOCKS5 proxy...");
    println!("🔌 Using SOCKS5 proxy (remote DNS): {}", proxy_url);

    let mut ws_stream = connect_via_socks5_proxy(&url, &proxy_url).await?;
    println!("✅ Connected to Bitvavo via proxy!");

    // --- Authenticate ---
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .to_string();

    // Create HMAC signature
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .expect("HMAC can take key of any size");
    mac.update(timestamp.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());

    let auth_msg = format!(
        r#"{{"action":"authenticate","key":"{}","signature":"{}","timestamp":{}}}"#,
        api_key, signature, timestamp
    );

    println!("🔐 Sending authentication message...");
    let t_auth = Instant::now();
    ws_stream.send(Message::Text(auth_msg.clone())).await?;

    // Wait for auth response
    if let Some(Ok(Message::Text(msg))) = ws_stream.next().await {
        let elapsed_auth = t_auth.elapsed().as_micros() as f64 / 1000.0;
        println!("📥 Auth response: {}", msg);
        println!("⚡ Auth round-trip latency: {:.3} ms", elapsed_auth);

        if msg.contains("\"authenticated\":true") {
            println!("✅ Successfully authenticated to Bitvavo!");
        } else {
            println!("❌ Authentication failed or rejected");
            return Ok(());
        }
    } else {
        println!("❌ No auth response received");
        return Ok(());
    }

    // --- Test request (measure latency) ---
    let ping_msg = r#"{"action":"getTime"}"#;
    println!("📤 Sending post-auth test message: {}", ping_msg);
    let t_start = Instant::now();
    ws_stream.send(Message::Text(ping_msg.to_string())).await?;

    if let Some(msg) = ws_stream.next().await {
        let elapsed_ms = t_start.elapsed().as_micros() as f64 / 1000.0;
        match msg {
            Ok(Message::Text(txt)) => {
                println!("📥 Received: {}", txt);
                println!("⚡ Round-trip latency: {:.3} ms", elapsed_ms);
            }
            Ok(other) => println!("📥 Received non-text message: {:?}", other),
            Err(e) => println!("❌ WebSocket error: {}", e),
        }
    }

    println!("🛑 Closing connection");
    Ok(())
}

/// SOCKS5 + TLS + WebSocket connection helper
async fn connect_via_socks5_proxy(
    url: &Url,
    proxy_url: &str,
) -> Result<WebSocketStream<tokio_native_tls::TlsStream<Socks5Stream<TcpStream>>>> {
    let proxy_parts = proxy_url.trim_start_matches("socks5h://");
    let mut addrs_iter = proxy_parts.to_socket_addrs()?;
    let proxy_addr = addrs_iter
        .next()
        .ok_or_else(|| anyhow!("Invalid SOCKS5 proxy address"))?;

    let host = url.host_str().unwrap_or("ws.bitvavo.com");
    let port = url.port().unwrap_or(443);
    let target = format!("{}:{}", host, port);

    println!("🌐 Establishing SOCKS5 tunnel to {}", target);
    let socks_stream = Socks5Stream::connect(proxy_addr, target.clone()).await?;
    println!("✅ SOCKS5 tunnel established");

    let connector = TlsConnector::from(native_tls::TlsConnector::new()?);
    let tls_stream = connector.connect(host, socks_stream).await?;
    println!("🔐 TLS handshake complete");

    let request = url.clone().into_client_request()?;
    let (ws_stream, _) = client_async(request, tls_stream).await?;
    println!("✅ WebSocket handshake successful");

    Ok(ws_stream)
}
