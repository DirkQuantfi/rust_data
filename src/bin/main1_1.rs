use std::sync::Arc;
use tokio::sync::Mutex;

use futures_util::{StreamExt};
use tokio_tungstenite::tungstenite::Message;

use bv_rust::structures::Strategy;
use bv_rust::exchanges::bitvavo::websocket::bv_connect_authenticate_and_privatefeed_channel;
use uuid::Uuid;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let strat = Arc::new(Mutex::new(Strategy::new("SOL".to_string())));
    let bv_symbols = vec!["SOL-EUR".to_string()];
    
    let ws_writer_tx = bv_connect_authenticate_and_privatefeed_channel(&bv_symbols, strat.clone()).await?;
    
    let client_order_id = Uuid::new_v4().to_string();


    let order_msg = serde_json::json!({
        "action": "privateCreateOrder",
        "market": "SOL-EUR",
        "side": "buy",
        "orderType": "limit",
        "amount": "1",
        "price": "25.0",
        "clientOrderId": client_order_id,
        "operatorId": 30001
    });

    
    ws_writer_tx.lock().await.send(Message::Text(order_msg.to_string()))?;


    // Keep main alive
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}