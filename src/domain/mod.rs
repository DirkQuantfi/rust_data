use std::collections::HashMap;

#[derive(Debug, Clone, Copy, Default)]
pub struct Balance {
    pub available: f64,
    pub in_order: f64,
}

pub type BalanceBook = HashMap<String, Balance>;