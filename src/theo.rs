use crate::structures::{Strategy, PriceState}; // import your structs
use std::sync::Arc;                              // import Arc
use tokio::sync::Mutex;                          // async-friendly Mutex
use std::collections::HashMap;                  // import HashMap
use chrono::Local;                               // for timestamp formatting

/// Computes theoretical bid/ask based on current market data
pub async fn update_theo(
    mut strat: Strategy,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) -> Strategy {
    let map = state.lock().await;

    let binance_key = format!("{}-{}USDT", strat.primary, strat.symbol);
    let eur_key = "Spot-EURUSDT".to_string();
    let bitvavo_key = format!("Bitvavo-{}-EUR", strat.symbol);

    if let (Some(binance), Some(eur), Some(bitvavo)) =
        (map.get(&binance_key), map.get(&eur_key), map.get(&bitvavo_key))
    {
        if let (
            Some((binance_bid, _, binance_ask, _, _)),
            Some((eur_bid, _, eur_ask, _, _)),
            Some((bitvavo_bid, _, bitvavo_ask, _, _)),
        ) = (binance.buffer.back(), eur.buffer.back(), bitvavo.buffer.back())
        {
            strat.bid = *bitvavo_bid;
            strat.ask = *bitvavo_ask;

            strat.theo_bid = (binance_bid / eur_ask) * (1.0 - strat.bid_offset);
            strat.theo_ask = (binance_ask / eur_bid) * (1.0 + strat.sell_offset);
        }
    }

    strat
}

/// Updates bid/ask prices if they are outside the strategy's retention threshold
pub async fn update_orders_to_theo(strat: Arc<Mutex<Strategy>>) {
    let mut s = strat.lock().await;
    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");

    // Compare buy order with theo_bid
    if (s.theo_bid - s.buy_order_p).abs() / s.theo_bid > s.retention {
        s.buy_order_qmin1 = s.buy_order_q;
        s.buy_order_pmin1 = s.buy_order_p;
        s.buy_order_p = (s.theo_bid * 10f64.powi(s.decimals as i32)).round()
            / 10f64.powi(s.decimals as i32);
        println!("[{}][{}] Updated buy price to theo_bid: {}", now, s.symbol, s.buy_order_p);
    }

    // Compare sell order with theo_ask
    if (s.theo_ask - s.sell_order_p).abs() / s.theo_ask > s.retention {
        s.sell_order_qmin1 = s.sell_order_q;
        s.sell_order_pmin1 = s.sell_order_p;
        s.sell_order_p = (s.theo_ask * 10f64.powi(s.decimals as i32)).round()
            / 10f64.powi(s.decimals as i32);
        println!("[{}][{}] Updated sell price to theo_ask: {}", now, s.symbol, s.sell_order_p);
    }
}

/// Safely updates the strategy based on current price state and then updates orders
pub async fn update_strat(
    strat: Arc<Mutex<Strategy>>,
    state: Arc<Mutex<HashMap<String, PriceState>>>,
) {
    // Step 1: clone the current strategy
    let current_strat = {
        let s = strat.lock().await;
        (*s).clone()
    };

    // Step 2: compute new strategy asynchronously
    let new_strat = update_theo(current_strat, state.clone()).await;

    // Step 3: store back the updated strategy
    {
        let mut s = strat.lock().await;
        *s = new_strat;
    }

    // Step 4: update orders based on the new strategy
    update_orders_to_theo(strat.clone()).await;
}
