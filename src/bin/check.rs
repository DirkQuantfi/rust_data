use anyhow::Result;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde_json::Value;
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// Create a valid signed payload
fn sign_payload(api_secret: &str, query: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes()).unwrap();
    mac.update(query.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Place a limit order
async fn asterdex_place_order(
    client: &Client,
    api_key: &str,
    api_secret: &str,
    symbol: &str,
    side: &str, // "BUY" or "SELL"
    price: f64,
    quantity: f64,
) -> Result<Value> {
    let base_url = "https://fapi.asterdex.com/fapi/v1/order";
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis();

    let query = format!(
        "symbol={}&side={}&type=LIMIT&timeInForce=GTC&quantity={}&price={}&recvWindow=5000&timestamp={}",
        symbol, side, quantity, price, timestamp
    );

    let signature = sign_payload(api_secret, &query);
    let body = format!("{}&signature={}", query, signature);

    let res = client
        .post(base_url)
        .header("X-MBX-APIKEY", api_key)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await?;

    let text = res.text().await?;
    println!("📤 Place Order Response: {}", text);
    Ok(serde_json::from_str(&text)?)
}

/// Get open orders
async fn asterdex_open_orders(
    client: &Client,
    api_key: &str,
    api_secret: &str,
    symbol: &str,
) -> Result<Value> {
    let base_url = "https://fapi.asterdex.com/fapi/v1/openOrders";
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis();

    let query = format!("symbol={}&timestamp={}", symbol, timestamp);
    let signature = sign_payload(api_secret, &query);
    let final_url = format!("{}?{}&signature={}", base_url, query, signature);

    let res = client
        .get(&final_url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?;

    let text = res.text().await?;
    println!("📜 Open Orders: {}", text);
    Ok(serde_json::from_str(&text)?)
}

/// Cancel an active order
async fn asterdex_cancel_order(
    client: &Client,
    api_key: &str,
    api_secret: &str,
    symbol: &str,
    order_id: u64,
) -> Result<Value> {
    let base_url = "https://fapi.asterdex.com/fapi/v1/order";
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis();

    let query = format!("symbol={}&orderId={}&timestamp={}", symbol, order_id, timestamp);
    let signature = sign_payload(api_secret, &query);
    let body = format!("{}&signature={}", query, signature);

    let res = client
        .delete(base_url)
        .header("X-MBX-APIKEY", api_key)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await?;

    let text = res.text().await?;
    println!("❌ Cancel Order Response: {}", text);
    Ok(serde_json::from_str(&text)?)
}

/// Get account balance
async fn asterdex_account_balance(
    client: &Client,
    api_key: &str,
    api_secret: &str,
) -> Result<Value> {
    let base_url = "https://fapi.asterdex.com/fapi/v1/balance";
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis();

    let query = format!("timestamp={}", timestamp);
    let signature = sign_payload(api_secret, &query);
    let final_url = format!("{}?{}&signature={}", base_url, query, signature);

    let res = client
        .get(&final_url)
        .header("X-MBX-APIKEY", api_key)
        .send()
        .await?;

    let text = res.text().await?;
    println!("💰 Account Balance: {}", text);
    Ok(serde_json::from_str(&text)?)
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let api_key = std::env::var("ASTER_KEY").expect("❌ Missing ASTER_API_KEY");
    let api_secret = std::env::var("ASTER_SECRET").expect("❌ Missing ASTER_API_SECRET");

    let client = Client::new();

    // 1️⃣ Place a limit order
    let order = asterdex_place_order(
        &client,
        &api_key,
        &api_secret,
        "BTCUSDT",
        "BUY",
        9000.0,
        0.01,
    )
    .await?;

    println!("✅ Order placed: {:?}", order);

    // 2️⃣ Fetch open orders
    let open_orders = asterdex_open_orders(&client, &api_key, &api_secret, "BTCUSDT").await?;
    println!("🧾 Open Orders: {:?}", open_orders);

    // If you have an orderId, you can cancel it:
    // let order_id = open_orders[0]["orderId"].as_u64().unwrap();
    // asterdex_cancel_order(&client, &api_key, &api_secret, "BTCUSDT", order_id).await?;

    // 3️⃣ Check account balance
    let balance = asterdex_account_balance(&client, &api_key, &api_secret).await?;
    println!("💰 Balance: {:?}", balance);

    Ok(())
}
