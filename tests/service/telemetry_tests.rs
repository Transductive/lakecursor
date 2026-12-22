use super::*;

#[tokio::test]
async fn metrics_arrive_over_otlp_grpc() {
    use opentelemetry_proto::tonic::{
        collector::metrics::v1::{
            ExportMetricsServiceRequest, ExportMetricsServiceResponse,
            metrics_service_server::{MetricsService, MetricsServiceServer},
        },
        metrics::v1::{metric::Data, number_data_point::Value as Number},
    };
    struct Collector(tokio::sync::mpsc::Sender<ExportMetricsServiceRequest>);
    #[tonic::async_trait]
    impl MetricsService for Collector {
        async fn export(
            &self,
            req: tonic::Request<ExportMetricsServiceRequest>,
        ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
            let _ = self.0.send(req.into_inner()).await;
            Ok(tonic::Response::new(Default::default()))
        }
    }
    let s = memory().await;
    s.report(Event {
        observed_head: true,
        bytes: Some(600),
        parent: "base".into(),
        ..event("a", "revision.observed", "head")
    })
    .await
    .unwrap();
    s.report(Event {
        processed_records: Some(14),
        kind: "consumer.processed".into(),
        ..checkpoint("b", "base")
    })
    .await
    .unwrap();
    s.report(Event {
        consumer: "with-checkpoint".into(),
        kind: "consumer.processed".into(),
        ..checkpoint("read-head", "head")
    })
    .await
    .unwrap();
    s.report(Event {
        consumer: "with-checkpoint".into(),
        ..checkpoint("saved", "base")
    })
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(Collector(tx)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    lakecursor::telemetry::start(s, url, 1000).unwrap();
    let batch = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let metrics = &batch.resource_metrics[0].scope_metrics[0].metrics;
    let find = |name: &str| {
        metrics
            .iter()
            .find(|m| m.name == format!("lakecursor.reader.{name}"))
    };
    assert!(find("checkpoint.lag.records").is_none());
    let Some(Data::Gauge(g)) = &find("lag.bytes").unwrap().data else {
        panic!()
    };
    assert_eq!(g.data_points.len(), 2);
    assert_eq!(g.data_points[0].value, Some(Number::AsInt(600)));
    assert_eq!(g.data_points[1].value, Some(Number::AsInt(0)));
    assert_eq!(g.data_points[0].attributes.len(), 3);
    let Some(Data::Gauge(durable)) = &find("checkpoint.lag.bytes").unwrap().data else {
        panic!()
    };
    assert_eq!(durable.data_points.len(), 1);
    assert_eq!(
        durable.data_points[0].attributes,
        g.data_points[1].attributes
    );
    assert_eq!(durable.data_points[0].value, Some(Number::AsInt(600)));
    let Some(Data::Sum(sum)) = &find("processed.records").unwrap().data else {
        panic!()
    };
    assert_eq!(sum.data_points[0].value, Some(Number::AsInt(14)));
    assert!(sum.is_monotonic);
    task.abort();
}
