fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/api.proto");
    println!("cargo:rerun-if-changed=crates/offer-node/proto/makers.proto");
    tonic_prost_build::configure()
        .extern_path(".makers.v1", "::offer_node::proto")
        .compile_protos(&["proto/api.proto"], &["proto", "crates/offer-node/proto"])?;
    Ok(())
}
