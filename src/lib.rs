pub mod protocol {
    tonic::include_proto!("lakewatch.v1");
}
pub mod demo;
pub mod model;
pub mod server;
pub mod store;
mod web;
