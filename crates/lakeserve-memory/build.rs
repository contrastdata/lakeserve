fn main() {
    // The slots' gate is model-checked with `RUSTFLAGS="--cfg loom" cargo test -p lakeserve-memory
    // --release --lib slots::gate::loom_tests`.
    println!("cargo::rustc-check-cfg=cfg(loom)");
}
