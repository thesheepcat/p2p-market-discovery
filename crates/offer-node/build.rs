fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/offer.proto");
    prost_build::Config::new().compile_protos(&["proto/offer.proto"], &["proto/"])?;
    Ok(())
}
