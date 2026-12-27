pub mod protocol {
    tonic::include_proto!("lakecursor.v1");
}
mod archive;
pub mod auth;
pub mod demo;
mod disk;
#[cfg(feature = "kafka")]
pub mod kafka;
mod lineage;
pub mod model;
pub mod pace;
pub mod retention;
pub mod server;
pub mod store;
pub mod telemetry;
mod web;
