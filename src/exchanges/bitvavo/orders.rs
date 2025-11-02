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

    // ─── Create Order (with optional postOnly) ────────────────────────────────
    pub async fn create_order(
        &self,
        market: &str,
        side: &str,
        price: &str,
        amount: &str,
        tif: &str,
        client_order_id: &str,
        post_only: bool, // ✅ new argument
    ) -> Result<String> {
        let msg = json!({
            "action": "privateCreateOrder",
            "market": market,
            "side": side,
            "orderType": "limit",
            "amount": amount,
            "price": price,
            "timeInForce": tif,
            "postOnly": post_only, // ✅ ensures it will not take liquidity
            "clientOrderId": client_order_id,
            "operatorId": 1000
        });

        self.send_via_global(msg.to_string()).await?;
        Ok(client_order_id.to_string())
    }

    // ─── Update Order (with optional postOnly) ────────────────────────────────
    pub async fn update_order(
        &self,
        market: &str,
        client_order_id: &str,
        price: &str,
        amount: &str,
        post_only: bool, // ✅ new argument
    ) -> Result<()> {
        let msg = json!({
            "action": "privateUpdateOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "price": price,
            "amount": amount,
            "postOnly": post_only, // ✅ ensure update respects maker-only rule
            "operatorId": 1000,
        });

        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }

    // ─── Cancel Order ────────────────────────────────────────────────
    pub async fn cancel_order(&self, market: &str, client_order_id: &str) -> Result<()> {
        let msg = json!({
            "action": "privateCancelOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "operatorId": 1000,
        });

        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }
}
