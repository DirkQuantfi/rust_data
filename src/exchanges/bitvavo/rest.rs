use anyhow::Result;
use reqwest::Client;
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::structures::Strategy;
use dotenv::dotenv;
use std::env;

#[derive(serde::Deserialize)]
struct Balance {
    symbol: String,
    available: String,
    inOrder: String,
}

pub async fn update_start_position(
    strat: Arc<Mutex<Strategy>>,
    symbol: &str,
) -> Result<()> {
    dotenv().ok();

    let api_key = env::var("BITVAVO_KEY")?;
    let api_secret = env::var("BITVAVO_SECRET")?;

    let client = reqwest::Client::new();
    let path = "/v2/balance";
    let url = format!("https://api.bitvavo.com{}", path);
    let timestamp = chrono::Utc::now().timestamp_millis().to_string();
    let body = ""; // GET request has empty body

    // HMAC signature: timestamp + method + path + body
    let signature = {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let mut mac = Hmac::<Sha256>::new_from_slice(api_secret.as_bytes())?;
        let payload = format!("{}GET{}{}", timestamp, path, body);
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    };

    let resp = client
        .get(&url)
        .header("Bitvavo-Access-Key", &api_key)
        .header("Bitvavo-Access-Signature", signature)
        .header("Bitvavo-Access-Timestamp", timestamp)
        .header("Bitvavo-Access-Window", "10000")
        .header("Content-Type", "application/json")
        .send()
        .await?;

    if !resp.status().is_success() {
        anyhow::bail!("Failed to fetch balance: {:?}", resp.status());
    }

    let balances: Vec<Balance> = resp.json().await?;
    for b in balances {
        if b.symbol == symbol {
            let available: f64 = b.available.parse()?;
            let in_order: f64 = b.inOrder.parse()?;
            let start_pos = available + in_order;

            let mut s = strat.lock().await;
            s.balance = available;
            s.start_position = start_pos - s.desired_position;
            s.position = start_pos - s.desired_position;

            println!(
                "[{}] Start position initialized: {} (available={} + inOrder={})",
                s.symbol, s.start_position, available, in_order
            );
            break;
        }
    }

    Ok(())
}