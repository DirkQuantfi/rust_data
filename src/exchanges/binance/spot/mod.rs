pub mod ws;
pub mod trades;
// re-export so main.rs can access directly
pub use ws::spawn_binance_spot_sync;