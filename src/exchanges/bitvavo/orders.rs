use anyhow::{anyhow, Result};
use serde_json::json;
use crate::exchanges::bitvavo::client::{BitvavoWebSocketClient, BV_WS_CLIENT};
use crate::utils::ts;

use crate::structures::orders::{OrderBook, OrderInfo};

use std::sync::Arc;
use std::time::Duration;
use tokio::task;
use std::sync::atomic::Ordering;
use crate::structures::InternalOrderStatus;
use dashmap::DashMap;

impl BitvavoWebSocketClient {
    
    pub async fn send_via_global(&self, msg: String) -> Result<()> {
        // Access global WS sender safely
        if let Some(lock) = BV_WS_CLIENT.get() {
            let guard = lock.read().unwrap(); // acquire read lock
            if let Some(sender) = guard.as_ref() {
                sender
                    .send(msg)
                    .map_err(|e| anyhow!("❌ WebSocket send failed: {}", e))
            } else {
                Err(anyhow!("❌ Bitvavo sender inactive (None)"))
            }
        } else {
            Err(anyhow!("❌ Global Bitvavo sender not initialized"))
        }
    }

    pub async fn create_order(
        &self,
        market: &str,
        side: &str,
        price: &str,
        amount: &str,
        tif: &str,
        client_order_id: &str,
        post_only: bool,
    ) -> Result<String> {
        let msg = json!({
            "action": "privateCreateOrder",
            "market": market,
            "side": side,
            "orderType": "limit",
            "amount": amount,
            "price": price,
            "timeInForce": tif,
            "postOnly": post_only,
            "clientOrderId": client_order_id,
            "operatorId": 1000
        });
    
        let human_ts = ts();
    
        println!(
            "[{}] CREATE | id={} qty={} side={} price={} market={} tif={} postOnly={}",
            human_ts, client_order_id, amount, side, price, market, tif, post_only
        );
    
        self.send_via_global(msg.to_string()).await?;
        Ok(client_order_id.to_string())
    }

    pub async fn update_order(
        &self,
        market: &str,
        client_order_id: &str,
        price: &str,
        amount: &str,
        post_only: bool,
    ) -> Result<()> {
        let msg = json!({
            "action": "privateUpdateOrder",
            "market": market,
            "clientOrderId": client_order_id,
            "price": price,
            "amount": amount,
            "postOnly": post_only,
            "operatorId": 1000,
        });
    
        let human_ts = ts();
    
        //println!(
        //    "[{}] UPDATE | id={} qty={} price={} market={} postOnly={}",
        //    human_ts, client_order_id, amount, price, market, post_only
        //);
    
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

        let human_ts = ts();

        //println!(
        //    "[{}] cancel | id={} market={}",
        //    human_ts, client_order_id, market
        //);

        self.send_via_global(msg.to_string()).await?;
        Ok(())
    }
}
