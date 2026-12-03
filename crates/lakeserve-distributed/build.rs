fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/lakeserve/plan/physical.proto");
    prost_build::Config::new()
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_well_known_types()
        .compile_protos(&["proto/lakeserve/plan/physical.proto"], &["proto"])?;
    Ok(())
}
