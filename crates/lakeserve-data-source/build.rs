use lakeserve_build_scripts::data_source::options::build_data_source_options;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    build_data_source_options("Avro", "avro")?;
    build_data_source_options("Binary", "binary")?;
    build_data_source_options("Csv", "csv")?;
    build_data_source_options("Json", "json")?;
    build_data_source_options("Parquet", "parquet")?;
    build_data_source_options("Text", "text")?;
    build_data_source_options("Xml", "xml")?;
    Ok(())
}
