use std::time::{SystemTime, UNIX_EPOCH};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use reqwest::Client;
use urlencoding::encode;
use anyhow::Result;
use std::env;
use dotenvy::dotenv;
use std::sync::Arc;

type HmacSha256 = Hmac<Sha256>;

/// Simple REST client for Aster DEX (Binance-compatible REST API)
pub struct AsterRest {
    client: Client,
    pub api_key: String,
    pub api_secret: String,
    pub base_url: String,
}

impl AsterRest {
    /// Create new REST client instance
    pub fn new() -> Self {
        dotenv().ok();

        let api_key = env::var("ASTER_KEY").expect("❌ Missing ASTER_KEY in .env");
        let api_secret = env::var("ASTER_SECRET").expect("❌ Missing ASTER_SECRET in .env");
        let base_url = env::var("ASTER_REST_URL")
            .unwrap_or_else(|_| "https://fapi.asterdex.com/fapi/v1".to_string());

        Self {
            client: Client::new(),
            api_key,
            api_secret,
            base_url,
        }
    }

    /// Sign query using HMAC SHA256
    fn sign(&self, query: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(self.api_secret.as_bytes()).expect("Invalid HMAC key");
        mac.update(query.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// Generate current timestamp in ms
    fn timestamp_ms() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis()
    }

    // ==============================================================
    // 🧭 Generic signed GET/POST/DELETE helper (for internal use)
    // ==============================================================
    pub async fn signed_request(
        &self,
        method: &str,
        endpoint: &str,
        params: Vec<(&str, String)>,
    ) -> Result<String> {
        let timestamp = Self::timestamp_ms();
        let mut all_params = params.clone();
        all_params.push(("timestamp", timestamp.to_string()));
        all_params.push(("recvWindow", "5000".to_string()));

        let query = all_params
            .iter()
            .map(|(k, v)| format!("{}={}", k, encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.sign(&query);
        let url = format!("{}/{}?{}&signature={}", self.base_url, endpoint, query, signature);

        let builder = match method {
            "GET" => self.client.get(&url),
            "POST" => self.client.post(&url),
            "DELETE" => self.client.delete(&url),
            _ => panic!("Unsupported HTTP method: {}", method),
        };

        let resp = builder
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        Ok(resp.text().await?)
    }

    // ==============================================================
    // 🔹 Trading Endpoints
    // ==============================================================

    /// Place a GTC (Good-Til-Cancelled) LIMIT order
/// Supports `clientOrderId` and logs full REST request/response
pub async fn place_order(
    &self,
    symbol: &str,
    side: &str,
    price: f64,
    qty: f64,
    tif: &str,                       // typically "GTC"
    client_order_id: Option<&str>,
) -> Result<String> {
    // --- 1️⃣ Build base params ---
    let mut params = vec![
        ("symbol", symbol.to_string()),
        ("side", side.to_uppercase()),
        ("type", "LIMIT".to_string()),         // ✅ hardcoded order type
        ("price", format!("{}", price)),
        ("quantity", format!("{}", qty)),
    ];

    // --- 2️⃣ Optional client order ID ---
    if let Some(cid) = client_order_id {
        params.push(("newClientOrderId", cid.to_string()));
    }

    // --- 3️⃣ Time-in-force (GTC / IOC / POST_ONLY) ---
    match tif {
        "POST_ONLY" => {
            params.push(("postOnly", "true".to_string()));
            params.push(("timeInForce", "GTX".to_string()));
        }
        "IOC" => {
            params.push(("timeInForce", "IOC".to_string()));
        }
        _ => {
            params.push(("timeInForce", tif.to_string()));
        }
    }

    // --- 4️⃣ Diagnostic logging ---
    println!("🚀 Placing order → {:?}", params);

    // --- 5️⃣ Send signed REST request ---
    let resp = self.signed_request("POST", "order", params).await?;

    // --- 6️⃣ Log raw response ---
    println!("🧾 REST Response: {}", resp);

    Ok(resp)
}
    
    /// Cancel an active order (by orderId or clientOrderId)
    pub async fn cancel_order(
        &self,
        symbol: &str,
        order_id: Option<&str>,
        client_order_id: Option<&str>,
    ) -> Result<String> {
        let mut params = vec![("symbol", symbol.to_string())];

        if let Some(id) = order_id {
            params.push(("orderId", id.to_string()));
        }
        if let Some(cid) = client_order_id {
            params.push(("origClientOrderId", cid.to_string()));
        }

        self.signed_request("DELETE", "order", params).await
    }

    /// Get all open orders
    pub async fn get_open_orders(&self, symbol: Option<&str>) -> Result<String> {
        let mut params = vec![];
        if let Some(sym) = symbol {
            params.push(("symbol", sym.to_string()));
        }
        self.signed_request("GET", "openOrders", params).await
    }

    /// Check account info (balances, positions, etc.)
    pub async fn get_account_info(&self) -> Result<String> {
        self.signed_request("GET", "account", vec![]).await
    }

    // ==============================================================
    // 🔹 User Stream (private WS)
    // ==============================================================

    pub async fn create_listen_key(&self) -> Result<String> {
        let resp = self
            .client
            .post(format!("{}/listenKey", self.base_url))
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        let json: serde_json::Value = serde_json::from_str(&resp.text().await?)?;
        Ok(json["listenKey"].as_str().unwrap_or_default().to_string())
    }

    pub async fn keepalive_listen_key(&self) -> Result<()> {
        let resp = self
            .client
            .put(format!("{}/listenKey", self.base_url))
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        if resp.status().is_success() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Failed to refresh listen key: {}",
                resp.text().await?
            ))
        }
    }
}

