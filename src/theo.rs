use crate::structures::{Strategy, PriceState}; // import your structs
use std::sync::Arc;                              // import Arc
use tokio::sync::Mutex;                          // async-friendly Mutex
use std::collections::HashMap;                  // import HashMap
use chrono::Local; // Add this at the top of your file




pub async fn update_theo(
    mut strat: Strategy,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) -> Strategy {
    let map = state.lock().await;

    let sui_key = "Spot-SUIUSDT";
    let eur_key = "Spot-EURUSDT";
    let bv_key = "Bitvavo-SUI-EUR";

    if let (Some(sui), Some(eur), Some(bv)) =
        (map.get(sui_key), map.get(eur_key), map.get(bv_key))
    {
        if let (
            Some((sui_bid, _, sui_ask, _, _)),
            Some((eur_bid, _, eur_ask, _, _)),
            Some((bv_bid, _, bv_ask, _, _)),
        ) = (sui.buffer.back(), eur.buffer.back(), bv.buffer.back())
        {
            strat.bid = *bv_bid;
            strat.ask = *bv_ask;

            strat.theo_bid = (sui_bid / eur_ask)*(1.0-strat.bid_offset) ;
            strat.theo_ask = (sui_ask / eur_bid)*(1.0+strat.sell_offset);

            let sui_mid = (sui_bid + sui_ask) / 2.0;
            let eur_mid = (eur_bid + eur_ask) / 2.0;
            let theo_mid = sui_mid / eur_mid;

            strat.theo_ask = theo_mid.max(strat.theo_ask);
        }
    }

    strat
}


/// Updates bid/ask prices if they are outside the strategy's retention threshold
pub async fn update_orders_to_theo(strat: Arc<Mutex<Strategy>>) {
    let mut s = strat.lock().await;

    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f"); // e.g., 2025-09-08 13:45:23.123

    // Compare buy order with theo_bid
    if (s.theo_bid - s.buy_order_p).abs()/s.theo_bid > s.retention {
        s.buy_order_qmin1 = s.buy_order_q;  
        s.buy_order_pmin1 = s.buy_order_p;
        s.buy_order_p =(s.theo_bid * 10f64.powi(s.decimals as i32)).round() / 10f64.powi(s.decimals as i32);  
        println!(
            "[{}][{}] Updated buy price to theo_bid: {:.6}",
            now, s.symbol, s.buy_order_p
        );
    }

    // Compare sell order with theo_ask
    if (s.theo_ask - s.sell_order_p).abs()/s.theo_ask > s.retention {
        s.sell_order_qmin1 = s.sell_order_q;  
        s.sell_order_pmin1 = s.sell_order_p;  
        s.sell_order_p = (s.theo_ask * 10f64.powi(s.decimals as i32)).round() / 10f64.powi(s.decimals as i32);
        println!(
            "[{}][{}] Updated sell price to theo_ask: {:.6}",
            now, s.symbol, s.sell_order_p
        );
    }
}
