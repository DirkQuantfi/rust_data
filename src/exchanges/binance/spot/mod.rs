pub mod ws;
// re-export so main.rs can access directly
pub use ws::spawn_binance_spot_ws_atomic;