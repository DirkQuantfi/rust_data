use bv_rust::domain::BalanceBook;
use bv_rust::exchanges::bitvavo::rest::BitvavoRest;

use anyhow::Result;
use dotenv::dotenv;
use std::env;
use tracing_subscriber::{EnvFilter, fmt::SubscriberBuilder};

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    SubscriberBuilder::default()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    init_tracing();

    let key = env::var("BITVAVO_KEY")?;
    let secret = env::var("BITVAVO_SECRET")?;
    let base = env::var("BITVAVO_BASE").unwrap_or_else(|_| "https://api.bitvavo.com".into());
    let window_ms: i64 = env::var("BITVAVO_WINDOW_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);

    let bv = BitvavoRest::new(base, key, secret, window_ms);

    let balances: BalanceBook = bv.get_balances().await?;

    for (asset, bal) in &balances {
        tracing::info!(
            "Balance for {}: available = {}, in_order = {}",
            asset,
            bal.available,
            bal.in_order
        );
    }

    Ok(())
}
