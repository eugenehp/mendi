fn main() -> Result<(), Box<dyn std::error::Error>> {
    prost_build::compile_protos(&["proto/device_v4.proto"], &["proto/"])?;
    Ok(())
}
