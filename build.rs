fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    let mut builder = tonic_prost_build::configure();
    for field in [
        "Event.spark_batch",
        "Event.kafka_offsets",
        "Event.table_materialization",
        "SparkBatch.engine_version",
        "SparkBatch.file_position",
        "SparkBatch.added_files",
        "SparkBatch.input_rows",
        "SparkBatch.duration_ms",
        "SparkBatch.input_rows_per_second",
        "SparkBatch.processed_rows_per_second",
    ] {
        builder =
            builder.field_attribute(field, "#[serde(skip_serializing_if = \"Option::is_none\")]");
    }
    builder
        .message_attribute(".", "#[derive(serde::Serialize, serde::Deserialize)]")
        .message_attribute("Event", "#[serde(default, deny_unknown_fields)]")
        .message_attribute("KafkaOffsets", "#[serde(default, deny_unknown_fields)]")
        .message_attribute("KafkaPartition", "#[serde(default, deny_unknown_fields)]")
        .message_attribute(
            "TableMaterialization",
            "#[serde(default, deny_unknown_fields)]",
        )
        .message_attribute(
            "MaterializedPartition",
            "#[serde(default, deny_unknown_fields)]",
        )
        .field_attribute("Event.kind", "#[serde(rename = \"type\")]")
        .compile_with_config(config, &["proto/lakecursor.proto"], &["proto"])?;
    Ok(())
}
