use anyhow::Result;
use onnxruntime::{
    environment::Environment,
    session::Session,
    GraphOptimizationLevel,
    tensor::OrtOwnedTensor,
};
use std::collections::HashMap;
use std::fs;
use std::time::Instant;

// --- DUMMY DATA STRUCTURES ---
// These are included to make the example self-contained and runnable.
// In a real application, they would be in their own modules.
#[derive(Default, Debug, Clone)]
pub struct FeatureTemplate {
    pub feature_list: Vec<String>,
}

fn load_feature_template(path: &str) -> Result<FeatureTemplate> {
    let feature_json = fs::read_to_string(path)?;
    let feature_list: Vec<String> = serde_json::from_str(&feature_json)?;
    Ok(FeatureTemplate { feature_list })
}

fn main() -> anyhow::Result<()> {
    // --- Configuration ---
    // Make sure these paths are correct for your system
    let model_path = "models/lgbm_perp_SOL.onnx";
    let features_path = "models/lgbm_perp_SOL_features.json";

    // Load feature template
    let feature_template = load_feature_template(features_path)?;
    let feature_count = feature_template.feature_list.len();

    // Fill dummy features (all zeros initially)
    let feature_values = vec![0.0_f32; feature_count];

    // --- ONNX SETUP (Single-threaded) ---
    // The Environment and Session are created directly in main.
    // Their lifetimes are tied to the function scope.
    let env = Environment::builder()
        .with_name("autotrader-benchmark")
        .build()?;
    let mut session = env.new_session_builder()?
        .with_optimization_level(GraphOptimizationLevel::Basic)?
        .with_model_from_file(model_path)?;

    const TOTAL_PREDICTIONS: usize = 1_000_000;
    
    // Time measurement start
    let start = Instant::now();

    for _ in 0..TOTAL_PREDICTIONS {
        // Build the input array for ONNX
        let input_array = ndarray::Array::from_shape_vec(
            (1, feature_count), 
            feature_values.clone()
        )?;

        // Run the inference directly. No channels, no thread hopping.
        let outputs: Vec<OrtOwnedTensor<f32, _>> = session.run(vec![input_array.into_dyn()])?;
        
        // Extract the result (we discard it for the benchmark)
        let _prediction = outputs[0].as_slice().unwrap();
    }

    let elapsed = start.elapsed();
    let elapsed_micros = elapsed.as_micros();
    let avg_micros = elapsed_micros as f64 / TOTAL_PREDICTIONS as f64;

    println!(
        "Completed {} predictions in single-threaded mode",
        TOTAL_PREDICTIONS
    );
    println!("Total time: {:.3} s", elapsed.as_secs_f64());
    println!("Average time per prediction: {:.3} µs", avg_micros);

    Ok(())
}
