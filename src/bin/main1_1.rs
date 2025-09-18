use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::tungstenite::Message;

use bv_rust::structures::Strategy;
use bv_rust::exchanges::bitvavo::ws::{
    bv_connect_authenticated_ws, spawn_writer_channel_with_feed,
};
//use bv_rust::exchanges::binance::bbo::spawn_binance_bbo; // your existing Binance BBO WS function

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // --- Shared Strategy state ---
    let strat = Arc::new(Mutex::new(Strategy::new("SOL".to_string())));

    // --- Bitvavo symbols ---
    let bv_symbols = vec!["SOL-EUR".to_string()];

    // --- Connect Bitvavo WS + spawn writer & supervised feed ---
    let (bv_write, bv_read) = bv_connect_authenticated_ws(&bv_symbols).await?;
    let ws_writer_tx = spawn_writer_channel_with_feed(bv_write, bv_symbols.clone(), strat.clone());

    // --- Spawn Binance BBO thread ---
    //let binance_symbols = vec!["SOLUSDT".to_string()];
    //spawn_binance_bbo(binance_symbols, strat.clone()).await;

    // --- Example: send a test order to Bitvavo ---
    let order_msg = serde_json::json!({
        "action": "privateCreateOrder",
        "market": "SOL-EUR",
        "side": "buy",
        "orderType": "limit",
        "amount": "1",
        "price": "25.0",
        "clientOrderId": "my_test_order",
        "operatorId": 30001
    });

    ws_writer_tx.lock().await.send(Message::Text(order_msg.to_string()))?;

    // --- Keep main alive ---
    loop {
        sleep(Duration::from_secs(60)).await;
    }
}
