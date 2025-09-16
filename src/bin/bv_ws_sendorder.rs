use hmac::{Hmac, Mac};
use sha2::Sha256;
use hex;
use dotenv::dotenv;
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use url::Url;

type HmacSha256 = Hmac<Sha256>;

fn create_signature_hex(timestamp: i64, method: &str, path: &str, secret: &str) -> String {
    let message = format!("{}{}{}", timestamp, method, path);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");
    mac.update(message.as_bytes());
    let result = mac.finalize();
    let code_bytes = result.into_bytes();
    hex::encode(code_bytes)
}

fn now_ms() -> i64 {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    duration.as_millis() as i64
}

#[derive(Serialize)]
struct AuthMessage<'a> {
    action: &'a str,
    key: &'a str,
    signature: &'a str,
    timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    window: Option<u64>,
}

#[derive(Serialize)]
struct CreateOrder<'a> {
    action: &'a str,
    #[serde(rename = "requestId")]
    request_id: u64,
    market: &'a str,
    side: &'a str,
    orderType: &'a str,
    amount: Option<&'a str>,
    amountQuote: Option<&'a str>,
    price: Option<&'a str>,
    timeInForce: Option<&'a str>,
    #[serde(rename = "clientOrderId")]
    client_order_id: Option<&'a str>,
    #[serde(rename = "operatorId")]
    operator_id: Option<u64>,
}

#[derive(Serialize)]
struct CancelOrder<'a> {
    action: &'a str,
    #[serde(rename = "requestId")]
    request_id: u64,
    market: &'a str,
    #[serde(rename = "orderId")]
    order_id: &'a str,
    #[serde(rename = "operatorId")]
    operator_id: Option<u64>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();

    let api_key = env::var("BITVAVO_KEY")?;
    let api_secret = env::var("BITVAVO_SECRET")?;
    let operator_id: u64 = env::var("BITVAVO_OPERATOR_ID")
        .unwrap_or_else(|_| "30001".to_string())
        .parse()
        .unwrap_or(30001);

    let timestamp = now_ms();
    let method = "GET";
    let path = "/v2/websocket";

    let signature = create_signature_hex(timestamp, method, path, &api_secret);

    println!("Timestamp: {}", timestamp);
    println!("Signature: {}", &signature);

    let url = Url::parse("wss://ws.bitvavo.com/v2/")?;
    let (ws_stream, _) = connect_async(url).await?;
    println!("WebSocket connected");

    let (mut write, mut read) = ws_stream.split();

    let auth_msg = AuthMessage {
        action: "authenticate",
        key: &api_key,
        signature: &signature,
        timestamp,
        window: Some(10_000),
    };

    let auth_json = serde_json::to_string(&auth_msg)?;
    println!("Sending auth message: {}", auth_json);
    write.send(Message::Text(auth_json)).await?;

    let mut request_id = 1u64;
    let mut cancel_sent = false;

    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Text(txt)) => {
                println!("Received message: {}", txt);

                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&txt) {
                    if value.get("event") == Some(&serde_json::Value::String("authenticate".to_string())) {
                        if value.get("errorCode").is_none() {
                            // Auth successful → send order
                            let order = CreateOrder {
                                action: "privateCreateOrder",
                                request_id,
                                market: "TIA-USDC",
                                side: "buy",
                                orderType: "limit",
                                amount: Some("7"),
                                amountQuote: None,
                                price: Some("1"),
                                timeInForce: Some("GTC"),
                                client_order_id: Some("2be7d0df-d8dc-7b93-a550-8876f3b39316"),
                                operator_id: Some(operator_id),
                            };

                            let order_json = serde_json::to_string(&order)?;
                            println!("Sending order message: {}", order_json);
                            write.send(Message::Text(order_json)).await?;

                            request_id += 1;
                        } else {
                            eprintln!("Auth error: {:?}", value);
                            break;
                        }
                    } else if value.get("action") == Some(&serde_json::Value::String("privateCreateOrder".to_string())) && !cancel_sent {
                        // Received order response, now send cancel
                        if let Some(response) = value.get("response") {
                            if let Some(order_id) = response.get("orderId").and_then(|v| v.as_str()) {
                                println!("Order created with orderId: {}", order_id);

                                let cancel_order = CancelOrder {
                                    action: "privateCancelOrder",
                                    request_id,
                                    market: "TIA-USDC",
                                    order_id,
                                    operator_id: Some(operator_id),
                                };

                                let cancel_json = serde_json::to_string(&cancel_order)?;
                                println!("Sending cancel order message: {}", cancel_json);
                                write.send(Message::Text(cancel_json)).await?;
                                request_id += 1;
                                cancel_sent = true; // Only send cancel once
                            }
                        }
                    } else if value.get("action") == Some(&serde_json::Value::String("privateCancelOrder".to_string())) {
                        println!("Cancel order response: {}", txt);
                    } else {
                        println!("Other message: {}", txt);
                    }
                }
            }
            Ok(Message::Close(_)) => {
                println!("WebSocket closed");
                break;
            }
            Err(e) => {
                eprintln!("WebSocket error: {}", e);
                break;
            }
            _ => {}
        }
    }

    Ok(())
}
