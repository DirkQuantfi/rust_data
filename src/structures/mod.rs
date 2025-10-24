pub mod orders;
pub mod features;
pub mod theo;
pub mod strategy;
pub mod price_state;

pub use orders::*;
pub use features::*;
pub use theo::*;
pub use strategy::*;
pub use price_state::*;

use dashmap::DashMap;
use std::sync::Arc;

// ✅ Make sure the Theo struct itself is declared as `pub` in `theo.rs`
pub use crate::structures::theo::Theo; // re-export publicly

// ✅ Shared TheoMap type (thread-safe, concurrent access)
pub type TheoMap = Arc<DashMap<String, Arc<Theo>>>;
