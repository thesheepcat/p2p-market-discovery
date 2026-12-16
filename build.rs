fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/api.proto");
    println!("cargo:rerun-if-changed=crates/discovery-node/proto/makers.proto");
    tonic_prost_build::configure()
        .extern_path(".makers.v1", "::discovery_node::proto")
        .compile_protos(&["proto/api.proto"], &["proto", "crates/discovery-node/proto"])?;
    Ok(())
}
