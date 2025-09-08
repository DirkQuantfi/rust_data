use reqwest::Client;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use hex;
use std::time::{SystemTime, UNIX_EPOCH};
use serde_json::json;


use dotenv::dotenv;
use std::env;

type HmacSha256 = Hmac<Sha256>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {

    // Create your wallet signer from private key hex string
    dotenv().ok();

    let api_key  = env::var("api_key").expect("Missing `secret_key` in .env");
    let api_secret  = env::var("api_secret").expect("Missing `secret_key` in .env");
    let base_url = "https://api.bitvavo.com/v2";

    // --- Timestamp in ms ---
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();

    // --- Body ---
    let body = json!({
        "market": "SUI-EUR",
        "side": "buy",         // or "sell"
        "orderType": "limit",
        "amount": "2",        // amount of SUI
        "price": "2.90",       // limit price in EUR
    });

    // --- Pre-sign string ---
    let method = "POST";
    let path = "/order";
    let presign = format!("{}{}{}{}", timestamp, method, path, body.to_string());

    // --- HMAC SHA256 ---
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())?;
    mac.update(presign.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());

    // --- Send request ---
    let client = Client::new();
    let res = client
        .post(format!("{}{}", base_url, path))
        .header("Bitvavo-Access-Key", api_key)
        .header("Bitvavo-Access-Signature", signature)
        .header("Bitvavo-Access-Timestamp", timestamp.to_string())
        .header("Bitvavo-Access-Window", "10000") // 10s validity
        .json(&body)
        .send()
        .await?;

    let text = res.text().await?;
    println!("Response: {}", text);

    Ok(())
}
