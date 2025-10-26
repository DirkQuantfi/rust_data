use rust_lgbm::exchanges::bitvavo::client::BitvavoWebSocketClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    BitvavoWebSocketClient::init_bitvavo_client().await?;

    // Acquire and connect
    let client_arc = BITVAVO_CLIENT.get().unwrap().clone();
    {
        let mut c = client_arc.lock().await;
        c.connect_and_authenticate().await?;
    }

    // Example order:
    {
        let c = client_arc.lock().await;
        c.update_order("ETH-EUR", "your-order-id", Some("3409.50"), Some("0.002")).await?;
    }

    Ok(())
}