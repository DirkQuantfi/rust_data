use serde::{Deserialize, Serialize};

// Balance struct from REST API
#[derive(Debug, Deserialize, Clone)]
pub struct RawBalance {
    pub symbol: String,
    pub available: String,
    #[serde(rename = "inOrder")]
    pub in_order: String,
}

// WebSocket auth message
#[derive(Serialize)]
pub struct AuthMessage<'a> {
    pub action: &'a str,
    pub key: &'a str,
    pub signature: &'a str,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<u64>,
}

// WebSocket create order
#[derive(Serialize)]
pub struct CreateOrder<'a> {
    pub action: &'a str,
    #[serde(rename = "requestId")]
    pub request_id: u64,
    pub market: String,
    pub side: &'a str,
    pub orderType: &'a str,
    pub amount: Option<&'a str>,
    pub amountQuote: Option<&'a str>,
    pub price: Option<String>,
    pub timeInForce: Option<&'a str>,
    #[serde(rename = "clientOrderId")]
    pub client_order_id: Option<&'a str>,
    #[serde(rename = "operatorId")]
    pub operator_id: Option<u64>,
}

// WebSocket cancel order
#[derive(Serialize)]
pub struct CancelOrder<'a> {
    pub action: &'a str,
    #[serde(rename = "requestId")]
    pub request_id: u64,
    pub market: &'a str,
    #[serde(rename = "orderId")]
    pub order_id: &'a str,
    #[serde(rename = "operatorId")]
    pub operator_id: Option<u64>,
}
