use anyhow::Result;
use std::{
    sync::Arc,
    thread,
    time::Duration,
};

use tracing_subscriber::EnvFilter;
use core_affinity::CoreId;
use dotenvy::dotenv;

use rustls::crypto::{CryptoProvider, aws_lc_rs};

use rust_lgbm::structures::atomic_price::AtomicPriceState;
use rust_lgbm::exchanges::bitvavo::bookticker::spawn_bitvavo_feed_atomic;
use rust_lgbm::exchanges::binance::bookticker::spawn_binance_bookticker_sync_spinning;
use rust_lgbm::exchanges::binance::trades::spawn_binance_spot_and_fut_sync;
use rust_lgbm::logger::logger::spawn_async_logger;

fn main() -> Result<()> {

    dotenv().ok(); 
    // ---------------------------------------------------------
    // Logging
    // ---------------------------------------------------------
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    CryptoProvider::install_default(aws_lc_rs::default_provider())
        .expect("Failed to install AWS-LC-RS provider");

    const UL: &str = "ETH";

    // ---------------------------------------------------------
    // Shared atomic market states
    // ---------------------------------------------------------
    let spans      = vec![10, 100, 1000];
    let fx_state   = Arc::new(AtomicPriceState::default());
    let bv_state   = Arc::new(AtomicPriceState::default());
    let perp_state = Arc::new(AtomicPriceState::default());
    let spot_state = Arc::new(AtomicPriceState::default());

    // ---------------------------------------------------------
    // Symbols
    // ---------------------------------------------------------
    let fx_symbol   = "EURUSDT".to_string();        
    let ul_symbol   = format!("{}USDT", UL);        
    let bv_symbol   = format!("{}-EUR", UL);        

    // ---------------------------------------------------------
    // Logger thread
    // ---------------------------------------------------------
    let logger_tx = spawn_async_logger();

    println!("=======================================================");
    println!("   🚀 Launching ALL FEEDS (FULL SYNC MODE)");
    println!("=======================================================");

    // ---------------------------------------------------------
    // 1) BINANCE BOOKTICKER (spinning TLS)
    // ---------------------------------------------------------
    let core_book = CoreId { id: 2 };

    println!("🚀 Starting Binance BookTicker TLS feeds…");

    spawn_binance_bookticker_sync_spinning("binance-futures".into(), ul_symbol.clone(), perp_state.clone(), Some(core_book));
    spawn_binance_bookticker_sync_spinning("binance".into(),         ul_symbol.clone(), spot_state.clone(), Some(core_book));
    spawn_binance_bookticker_sync_spinning("binance".into(),         fx_symbol.clone(), fx_state.clone(),   Some(core_book));

    // --- Bitvavo ticker ---
    spawn_bitvavo_feed_atomic(bv_symbol.clone(), bv_state.clone());

    // ---------------------------------------------------------
    // WS + INFER CORES
    // ---------------------------------------------------------
    let cores = core_affinity::get_core_ids().unwrap();

    let ws_core    = cores[1]; // WebSocket spin threads
    let infer_core = cores[2]; // ONNX inference

    // ---------------------------------------------------------
    // 2) BINANCE SPOT + FUT TRADES
    // ---------------------------------------------------------
    spawn_binance_spot_and_fut_sync(
        UL.to_string(),
        spot_state.clone(),
        fx_state.clone(),
        perp_state.clone(),
        bv_state.clone(),
        spans.clone(),
        ws_core,
        infer_core,
        logger_tx.clone(),
    );

    // ---------------------------------------------------------
    // Keep alive + snapshot printer
    // ---------------------------------------------------------
    loop {
       thread::sleep(Duration::from_secs(60));

        //println!("-------------------------------------------------");
        //perp_state.print_snapshot();
        //spot_state.print_snapshot();
        //fx_state.print_snapshot();
        //println!("-------------------------------------------------");
    }
}
