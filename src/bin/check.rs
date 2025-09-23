use anyhow::Result;
use std::sync::Arc;
use tokio::sync::Mutex;
use dotenv::dotenv;
use std::env;
use bv_rust::structures::Strategy;
use bv_rust::exchanges::bitvavo::rest::update_start_position;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    const SYMBOL: &str = "SOL";

    // Initialize Strategy
    let strat = Arc::new(Mutex::new(Strategy::new(SYMBOL.to_string())));

    // Debug: Print API key presence
    match env::var("BITVAVO_KEY") {
        Ok(k) => println!("✅ BITVAVO_KEY is set, length={}", k.len()),
        Err(_) => println!("❌ BITVAVO_KEY is missing"),
    }
    match env::var("BITVAVO_SECRET") {
        Ok(s) => println!("✅ BITVAVO_SECRET is set, length={}", s.len()),
        Err(_) => println!("❌ BITVAVO_SECRET is missing"),
    }

    // Call the function and catch errors
    println!("Fetching start position for {}", SYMBOL);
    match update_start_position(strat.clone(), SYMBOL).await {
        Ok(_) => println!("✅ Start position fetched successfully"),
        Err(e) => eprintln!("❌ Error fetching start position: {:?}", e),
    }

    // Print the strategy state after update
    let s = strat.lock().await;
    println!("Strategy state after update: {:?}", *s);

    Ok(())
}
