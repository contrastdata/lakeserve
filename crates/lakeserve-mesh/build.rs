fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/mesh.proto");
    prost_build::Config::new()
        .bytes([".lakeserve.mesh.RuntimeFilterPart.words"])
        .compile_protos(&["proto/mesh.proto"], &["proto"])?;
    Ok(())
}
