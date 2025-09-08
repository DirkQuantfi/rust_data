use std::env;

fn main() {
    // Pad naar de ONNX Runtime-bibliotheek op Linux
    let ort_lib_location = "/Users/dirk.van.abbema/onnxruntime-linux/lib";

    // Voeg de bibliotheeklocatie toe aan de zoekpaden voor de linker tijdens de compilatie
    println!("cargo:rustc-link-search=native={}", ort_lib_location);
    println!("cargo:warning=Linken met ONNX Runtime vanaf: {}", ort_lib_location);

    // Geef aan welke dynamische bibliotheek gelinkt moet worden
    println!("cargo:rustc-link-lib=dylib=onnxruntime");

    // Voeg de runtime zoekpad toe (RPATH) zodat de bibliotheek gevonden wordt bij uitvoering
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", ort_lib_location);
}