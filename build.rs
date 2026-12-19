fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure()
        .message_attribute(".", "#[derive(serde::Serialize, serde::Deserialize)]")
        .message_attribute("Event", "#[serde(default, deny_unknown_fields)]")
        .field_attribute("Event.kind", "#[serde(rename = \"type\")]")
        .compile_with_config(config, &["proto/lakewatch.proto"], &["proto"])?;
    Ok(())
}
