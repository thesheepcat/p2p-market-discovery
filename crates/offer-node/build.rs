fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/makers.proto");
    prost_build::Config::new().compile_protos(&["proto/makers.proto"], &["proto/"])?;
    Ok(())
}
