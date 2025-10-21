use anyhow::{Result, anyhow};
use dotenv::dotenv;
use reqwest::{Client, header};
use serde::{Deserialize, Serialize};
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

// ============================================================================
// Structs
// ============================================================================

#[derive(Debug, Clone)]
pub struct AsterRest {
    client: Client,
    api_key: String,
    api_secret: String,
    base_url: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct OrderResponse {
    #[serde(rename = "orderId")]
    pub order_id: Option<String>,
    pub symbol: Option<String>,
    pub status: Option<String>,
    #[serde(rename = "clientOrderId")]
    pub client_order_id: Option<String>,
    pub side: Option<String>,
    #[serde(rename = "type")]
    pub order_type: Option<String>,
    #[serde(rename = "origQty")]
    pub quantity: Option<String>,
    pub price: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Ticker {
    pub symbol: String,
    #[serde(rename = "bidPrice")]
    pub bid_price: f64,
    #[serde(rename = "askPrice")]
    pub ask_price: f64,
    #[serde(rename = "lastPrice")]
    pub last_price: f64,
}

// ============================================================================
// Implementation
// ============================================================================

impl AsterRest {
    pub fn new(api_key: String, api_secret: String, base_url: Option<String>) -> Self {
        let client = Client::new();
        let base_url = base_url.unwrap_or_else(|| "https://fapi.asterdex.com".to_string());
        Self { client, api_key, api_secret, base_url }
    }

    fn get_timestamp(&self) -> u128 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
    }

    fn sign(&self, query: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes()).unwrap();
        mac.update(query.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_request<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        endpoint: &str,
        params: Vec<(&str, String)>,
    ) -> Result<T> {
        let timestamp = self.get_timestamp();
        let mut all_params = params;
        all_params.push(("timestamp", timestamp.to_string()));

        let query_string = all_params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.sign(&query_string);
        let signed_query = format!("{}&signature={}", query_string, signature);
        let url = format!("{}/fapi/v1/{}", self.base_url, endpoint);

        println!("🌐 [{}] {}?{}", method, url, signed_query);

        let request = match method {
            "GET" => self.client.get(&format!("{}?{}", url, signed_query)),
            "POST" => self.client.post(&format!("{}?{}", url, signed_query)),
            "DELETE" => self.client.delete(&format!("{}?{}", url, signed_query)),
            _ => return Err(anyhow!("Unsupported HTTP method: {}", method)),
        };

        let response = request
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;

        if !status.is_success() {
            return Err(anyhow!("❌ HTTP {}: {}", status, text));
        }

        serde_json::from_str(&text)
            .map_err(|e| anyhow!("Failed to parse JSON: {}. Body: {}", e, text))
    }

    pub async fn ping(&self) -> Result<String> {
        let url = format!("{}/fapi/v1/ping", self.base_url);
        println!("🌐 [GET] {}", url);
        let resp = self.client.get(&url).send().await?;
        Ok(resp.text().await?)
    }

    pub async fn get_ticker(&self, symbol: &str) -> Result<Ticker> {
        let url = format!("{}/fapi/v1/ticker/bookTicker?symbol={}", self.base_url, symbol);
        println!("🌐 [GET] {}", url);
        let response = self.client.get(&url).send().await?;
    
        let text = response.text().await?;
        println!("🧾 Raw response: {}", text); // 👈 add this
    
        let ticker: Ticker = serde_json::from_str(&text)
            .map_err(|e| anyhow!("Failed to decode ticker: {}. Body: {}", e, text))?;
        Ok(ticker)
    }

    pub async fn place_order(
        &self,
        symbol: &str,
        side: &str,
        order_type: &str,
        quantity: f64,
        price: Option<f64>,
        post_only: bool,
    ) -> Result<OrderResponse> {
        let mut params = vec![
            ("symbol", symbol.to_string()),
            ("side", side.to_string()),
            ("type", order_type.to_string()),
            ("quantity", quantity.to_string()),
        ];

        if let Some(p) = price {
            params.push(("price", p.to_string()));
            params.push(("timeInForce", "GTC".to_string()));
        }

        if post_only {
            params.push(("newOrderRespType", "RESULT".to_string()));
            params.push(("reduceOnly", "false".to_string()));
        }

        // Try /order/test first
        match self.signed_request::<serde_json::Value>("POST", "order/test", params.clone()).await {
            Ok(_) => {
                println!("✅ /order/test succeeded (no real order placed).");
                Ok(OrderResponse {
                    order_id: None,
                    symbol: Some(symbol.to_string()),
                    status: Some("TEST_OK".to_string()),
                    client_order_id: None,
                    side: Some(side.to_string()),
                    order_type: Some(order_type.to_string()),
                    quantity: Some(quantity.to_string()),
                    price: price.map(|p| p.to_string()),
                })
            }
            Err(_) => {
                println!("⚠️ /order/test not supported — placing real order (safe distance).");
                self.signed_request("POST", "order", params).await
            }
        }
    }
}

// ============================================================================
// MAIN
// ============================================================================

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    println!("🚀 Aster DEX REST Test\n======================\n");

    let api_key = env::var("ASTER_KEY").expect("Missing ASTER_KEY in .env");
    let api_secret = env::var("ASTER_SECRET").expect("Missing ASTER_SECRET in .env");
    let base_url = env::var("ASTER_BASE_URL").unwrap_or_else(|_| "https://fapi.asterdex.com".to_string());

    let client = AsterRest::new(api_key, api_secret, Some(base_url));

    // 1️⃣ Ping test
    match client.ping().await {
        Ok(resp) => println!("✅ Ping OK: {}\n", resp),
        Err(e) => {
            eprintln!("❌ Ping failed: {}\n", e);
            return Ok(());
        }
    }

    // 2️⃣ Get ticker
    let symbol = "ETHUSDT";
    let ticker = match client.get_ticker(symbol).await {
        Ok(t) => {
            println!("✅ Ticker: {} bid={:.2} ask={:.2} last={:.2}\n", t.symbol, t.bid_price, t.ask_price, t.last_price);
            t
        }
        Err(e) => {
            eprintln!("❌ Failed to get ticker: {}\n", e);
            return Ok(());
        }
    };

    // 3️⃣ Safe test order
    let test_price = ticker.bid_price * 0.5; // 50% below market
    println!("📤 Placing test BUY order: {} @ {:.2}\n", symbol, test_price);

    match client.place_order(symbol, "BUY", "LIMIT", 0.001, Some(test_price), true).await {
        Ok(order) => println!("✅ Order Response: {:?}\n", order),
        Err(e) => eprintln!("❌ Failed to place order: {}\n", e),
    }

    println!("✅ Test complete!");
    Ok(())
}
