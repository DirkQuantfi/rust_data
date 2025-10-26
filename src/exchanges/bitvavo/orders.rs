use anyhow::{anyhow, Result};
use serde_json::json;
use crate::exchanges::bitvavo::client::{BitvavoWebSocketClient, BV_WS_CLIENT};

impl BitvavoWebSocketClient {
    // ─── Global Send Helper ───────────────────────────────────────────
    pub async fn send_via_global(&self, msg: String) -> Result<()> {
        if let Some(tx) = BV_WS_CLIENT.get() {
            tx.send(msg).map_err(|e| anyhow!(e.to_string()))
        } else {
            anyhow::bail!("❌ Global Bitvavo sender missing");
        }
    }

    // ─── Create Order ────────────────────────────────────────────────
    pub async fn create_order(
        &self,
        market: &String,
        side: &String,
        price: &String,
        amount: &String,
        tif: &String,
        client_order_id: &String,
    ) -> Result<String> {
        let msg = json!({
            "action": "privateCreateOrder",
            "market": market,
            "side": side,
            "orderType": "limit",
            "amount": amount,
            "price": price,
            "timeInForce": tif,
            "clientOrderId": client_order_id,
            "operatorId": 1000
        });

        //println!("🧾 [CREATE ORDER] {} | side={}", client_order_id, side);
        self.send_via_global(msg.to_string()).await?;
        Ok(client_order_id.clone())
    }

    // ─── Update Order ────────────────────────────────────────────────
    pub async fn update_order(
        &self,
        market: &String,
        client_order_id: &String,
        price: &String,
        amount: &String,
    ) -> Result<()> {
        let msg = json!({
            "action": "privateUpdateOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "price": price,
            "amount": amount,
            "operatorId": 1000,
        });

        //println!("✏️ [UPDATE ORDER] {}", client_order_id);
        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }

    // ─── Cancel Order ────────────────────────────────────────────────
    pub async fn cancel_order(&self, market: &String, client_order_id: &String) -> Result<()> {
        let msg = json!({
            "action": "privateCancelOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "operatorId": 1000,
        });

        //println!("❌ [CANCEL ORDER] {}", client_order_id);
        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }
}
