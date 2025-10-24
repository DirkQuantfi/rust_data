use anyhow::Result;
use dotenvy::dotenv;
use rust_lgbm::globals::{BITVAVO_CLIENT, init_bitvavo_client};

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let api_key = std::env::var("BV_KEY")?;
    let api_secret = std::env::var("BV_SECRET")?;
    init_bitvavo_client(api_key, api_secret).await;

    let client = BITVAVO_CLIENT.get().unwrap().clone();

    // Step 1 — connect & authenticate
    {
        let mut c = client.lock().await;
        c.connect_and_authenticate().await?;
    }

    println!("🚀 Ready — authenticated and listening...");

    // Step 2 — send order *AFTER* authentication
    {
        // ⚠️ Must be mutable again since `create_order` uses `&mut self`
        let mut c = client.lock().await;
        c.create_order("ETH-EUR", "buy", "1000.00", "0.01")?;
    }

    // Step 3 — keep running
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
}
