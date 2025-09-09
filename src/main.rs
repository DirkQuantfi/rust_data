use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, Instant, UNIX_EPOCH},
};
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use bv_rust::theo::{update_strat}; // keeping only used ones
use bv_rust::structures::{
    Strategy, PriceState, parse_binance_fut, parse_binance_spot, parse_bitvavo,
};
use chrono::{DateTime, NaiveDateTime, Utc};

// --- Helper to print all prices ---
async fn print_all_prices(state: Arc<Mutex<HashMap<String, PriceState>>>) {
    let map = state.lock().await;
    println!("------ Latest Prices ------");
    for (key, ps) in map.iter() {
        if let Some((bid, bid_sz, ask, ask_sz, ts)) = ps.last() {
            println!(
                "[{}] bid={:.4} ({:.3}) | ask={:.4} ({:.3}) | ts={}",
                key, bid, bid_sz, ask, ask_sz, ts
            );
        }
    }
    println!("---------------------------");
}

async fn print_strategy(strat: Arc<Mutex<Strategy>>) {
    let strat = strat.lock().await;
    println!("------ Strategy ------");
    println!("{:#?}", *strat); // Pretty-prints all fields
    println!("----------------------");
}

#[tokio::main]
async fn main() -> Result<()> {
    const UL: &str = "DOT";
    let state: Arc<Mutex<HashMap<String, PriceState>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let strat: Arc<Mutex<Strategy>> =
        Arc::new(Mutex::new(Strategy::new(format!("{}", UL))));

    // --- Binance Spot ---
    let spot_symbols = vec![format!("{}USDT", UL), "EURUSDT".to_string()];
    for symbol in spot_symbols {
        let url = format!(
            "wss://stream.binance.com:9443/ws/{}@bookTicker",
            symbol.to_lowercase()
        );
        let state_clone = state.clone();
        let strat_clone = strat.clone();
        let sym_copy = symbol.to_string();

        tokio::spawn(async move {
            if let Ok((ws_stream, _)) = connect_async(url).await {
                println!("Connected Spot WS for {}", sym_copy);
                let (_write, mut read) = ws_stream.split();

                while let Some(msg) = read.next().await {
                    if let Ok(WsMessage::Text(text)) = msg {
                        if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) =
                            parse_binance_spot(&text)
                        {
                            let mut map = state_clone.lock().await;
                            let entry = map.entry(format!("Spot-{}", sym)).or_default();
                            entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);
                            drop(map);

                            //update_strat(strat_clone.clone(), state_clone.clone()).await;
                        }
                    }
                }
            }
        });
    }

    // --- Binance Futures ---
    let fut_symbols = vec![format!("{}USDT", UL)];
    for symbol in fut_symbols {
        let url = format!(
            "wss://fstream.binance.com/ws/{}@bookTicker",
            symbol.to_lowercase()
        );
        let state_clone = state.clone();
        let strat_clone = strat.clone();
        let sym_copy = symbol.to_string();

        // cache for last prices
        let last_prices: Arc<Mutex<HashMap<String, (f64, f64)>>> =
            Arc::new(Mutex::new(HashMap::new()));

        tokio::spawn({
            let last_prices = last_prices.clone();
            async move {
                if let Ok((ws_stream, _)) = connect_async(url).await {
                    println!("Connected Futures WS for {}", sym_copy);
                    let (_write, mut read) = ws_stream.split();

                    while let Some(msg) = read.next().await {
                        if let Ok(WsMessage::Text(text)) = msg {
                            let process_start = Instant::now();

                            if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) =
                                parse_binance_fut(&text)
                            {
                                let now_ms = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .unwrap()
                                    .as_millis() as u64;
                                let net_latency = now_ms as i64 - ts as i64;

                                // Update state
                                let mut map = state_clone.lock().await;
                                let entry =
                                    map.entry(format!("Futures-{}", sym)).or_default();
                                entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);
                                drop(map);
                                update_strat(strat_clone.clone(), state_clone.clone()).await;

                                // --- only print when bid/ask changed ---
                                let mut lp = last_prices.lock().await;
                                let changed = match lp.get(&sym) {
                                    Some((last_bid, last_ask)) => {
                                        *last_bid != bid_px || *last_ask != ask_px
                                    }
                                    None => true,
                                };

                                if changed {
                                    lp.insert(sym.clone(), (bid_px, ask_px));

                                    // Format timestamps
                                    let ts_dt: DateTime<Utc> = DateTime::<Utc>::from_utc(
                                        NaiveDateTime::from_timestamp_millis(ts as i64).unwrap(),
                                        Utc,
                                    );
                                    let now_dt: DateTime<Utc> = DateTime::<Utc>::from_utc(
                                        NaiveDateTime::from_timestamp_millis(now_ms as i64).unwrap(),
                                        Utc,
                                    );
                                    let process_duration = process_start.elapsed().as_micros();
                                    println!("[{}] [{}] | bid={:.4}, ask={:.4} | net_latency={} ms | processing={} µs", ts_dt.format("%Y-%m-%d %H:%M:%S%.3f"), sym, bid_px, ask_px, net_latency, process_duration);
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    // --- Bitvavo ---
    let bv_symbols = vec![format!("{}-EUR", UL)];
    let state_clone = state.clone();
    tokio::spawn(async move {
        if let Ok((mut ws_stream, _)) = connect_async("wss://ws.bitvavo.com/v2/").await {
            println!("Connected Bitvavo WS");
            let subscribe_msg = serde_json::json!({
                "action": "subscribe",
                "channels": [{ "name": "book", "markets": bv_symbols }]
            });
            ws_stream
                .send(WsMessage::Text(subscribe_msg.to_string()))
                .await
                .unwrap();

            let (_write, mut read) = ws_stream.split();
            while let Some(msg) = read.next().await {
                if let Ok(WsMessage::Text(text)) = msg {
                    if let Some((sym, bid_px, bid_sz, ask_px, ask_sz, ts)) =
                        parse_bitvavo(&text)
                    {
                        let mut map = state_clone.lock().await;
                        let entry =
                            map.entry(format!("Bitvavo-{}", sym)).or_default();
                        entry.push(bid_px, bid_sz, ask_px, ask_sz, ts);
                    }
                }
            }
        }
    });

    // --- Print prices & strategy every 3 seconds ---
    let state_clone_for_loop = state.clone();
    let strat_clone_for_loop = strat.clone();

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            print_all_prices(state_clone_for_loop.clone()).await;
            print_strategy(strat_clone_for_loop.clone()).await;
        }
    });

    // Keep main alive
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}
