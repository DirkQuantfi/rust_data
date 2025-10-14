use std::time::{SystemTime, UNIX_EPOCH};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use reqwest::Client;
use urlencoding::encode;
use anyhow::Result;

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
    pub fn new(api_key: &str, api_secret: &str) -> Self {
        Self {
            client: Client::new(),
            api_key: api_key.to_string(),
            api_secret: api_secret.to_string(),
            base_url: "https://fapi.asterdex.com/fapi/v1".to_string(),
        }
    }

    /// Sign query using HMAC SHA256
    fn sign(&self, query: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC can take key of any size");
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

    /// 🔹 Place IOC or LIMIT order (signed TRADE endpoint)
    pub async fn place_order(
        &self,
        symbol: &str,
        side: &str,
        order_type: &str, // LIMIT or MARKET
        price: f64,
        qty: f64,
        tif: &str, // IOC, GTC, etc.
    ) -> Result<String> {
        let timestamp = Self::timestamp_ms();

        let params = vec![
            ("symbol", symbol.to_string()),
            ("side", side.to_uppercase()),
            ("type", order_type.to_uppercase()),
            ("timeInForce", tif.to_string()),
            ("price", format!("{}", price)),
            ("quantity", format!("{}", qty)),
            ("recvWindow", "5000".to_string()),
            ("timestamp", format!("{}", timestamp)),
        ];

        let query = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.sign(&query);
        let url = format!("{}/order?{}&signature={}", self.base_url, query, signature);

        let resp = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        Ok(resp.text().await?)
    }

    /// 🔹 Cancel active order (by orderId or clientOrderId)
    pub async fn cancel_order(
        &self,
        symbol: &str,
        client_order_id: Option<&str>,
    ) -> Result<String> {
        let timestamp = Self::timestamp_ms();

        let mut params = vec![
            ("symbol", symbol.to_string()),
            ("recvWindow", "5000".to_string()),
            ("timestamp", format!("{}", timestamp)),
        ];

        if let Some(cid) = client_order_id {
            params.push(("origClientOrderId", cid.to_string()));
        }

        let query = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.sign(&query);
        let url = format!("{}/order?{}&signature={}", self.base_url, query, signature);

        let resp = self
            .client
            .delete(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        Ok(resp.text().await?)
    }

    /// 🔹 Get open orders
    pub async fn get_open_orders(&self, symbol: Option<&str>) -> Result<String> {
        let timestamp = Self::timestamp_ms();

        let mut params = vec![
            ("recvWindow", "5000".to_string()),
            ("timestamp", format!("{}", timestamp)),
        ];

        if let Some(s) = symbol {
            params.push(("symbol", s.to_string()));
        }

        let query = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.sign(&query);
        let url = format!("{}/openOrders?{}&signature={}", self.base_url, query, signature);

        let resp = self
            .client
            .get(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        Ok(resp.text().await?)
    }

    /// 🔹 Check account info (balances, positions, etc.)
    pub async fn get_account_info(&self) -> Result<String> {
        let timestamp = Self::timestamp_ms();

        let query = format!("recvWindow=5000&timestamp={}", timestamp);
        let signature = self.sign(&query);
        let url = format!("{}/account?{}&signature={}", self.base_url, query, signature);

        let resp = self
            .client
            .get(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        Ok(resp.text().await?)
    }
}
