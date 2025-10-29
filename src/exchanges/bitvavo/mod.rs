use std::sync::Arc;
use tokio::sync::{Mutex, mpsc::UnboundedSender};
use once_cell::sync::OnceCell;
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};

use crate::structures::{Strategy};
use crate::structures::orders::OrderBook;

// ─── Submodules ────────────────────────────────────────────────────────────────
pub mod client;
pub mod feed;
pub mod orders;
pub mod market;


// ─── Re-exports ────────────────────────────────────────────────────────────────
pub use client::BitvavoWebSocketClient;
pub use feed::{handle_bitvavo_message, update_order_status};
pub use client::BITVAVO_CLIENT;

