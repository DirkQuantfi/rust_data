
use bv_rust::prediction::{
    extract_uls_from_features, spawn_binance_futures_ws_inference, FeatureState, PriceState,
};
use onnxruntime::environment::Environment;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Load feature list
    let feature_json = fs::read_to_string("models/lgbm_perp_SOL_features.json")?;
    let feature_list: Vec<String> = serde_json::from_str(&feature_json)?;

    // Determine ULs dynamically
    let uls = extract_uls_from_features(&feature_list);
    println!("Monitoring ULs: {:?}", uls);

    let price_states = Arc::new(RwLock::new(HashMap::<String, PriceState>::new()));
    let features = Arc::new(RwLock::new(FeatureState::default()));
    let ema_windows = vec![3, 30];

    // Load ONNX model
    let env = Environment::builder().with_name("bv_rust").build()?;
    let mut session = env
        .new_session_builder()?
        .with_model_from_file("models/lgbm_perp_SOL.onnx")?;

    // Initialize price states
    {
        let mut ps_map = price_states.write();
        for ul in &uls {
            ps_map.insert(ul.clone(), PriceState::default());
        }
    }

    // Spawn inference loop
    spawn_binance_futures_ws_inference(
        uls,
        feature_list,
        price_states,
        features,
        ema_windows,
        session,
    )
    .await?;

    Ok(())
}
