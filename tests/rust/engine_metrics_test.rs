#![cfg(all(feature = "cpu", feature = "ready"))]

mod common;

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    routing::get,
    Router,
};
use http_body_util::BodyExt;
use metrics_exporter_prometheus::PrometheusBuilder;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use vllm_router_rs::{
    config::{RouterConfig, RoutingMode},
    core::{BasicWorker, WorkerRegistry, WorkerType},
    engine_metrics::{scrape_engine_metrics, PROMETHEUS_CONTENT_TYPE},
    routers::{RouterFactory, RouterTrait},
};

async fn spawn(app: Router) -> (String, JoinHandle<()>) {
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", ln.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move { axum::serve(ln, app).await.unwrap() }),
    )
}

async fn mock_worker(status: StatusCode, body: &'static str) -> (String, JoinHandle<()>) {
    spawn(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route("/metrics", get(move || async move { (status, body) })),
    )
    .await
}

async fn get_text(app: &Router, uri: &str) -> (StatusCode, Option<String>, String) {
    let resp = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, ct, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test(flavor = "current_thread")]
async fn pd_aggregates_workers_skips_failures_and_counts_errors() {
    let (p1_url, p1) = mock_worker(
        StatusCode::OK,
        "# HELP vllm:request_success_total Successful requests.\n\
         # TYPE vllm:request_success_total counter\n\
         vllm:request_success_total{engine=\"0\"} 12.0\n",
    )
    .await;
    let (d1_url, d1) = mock_worker(
        StatusCode::OK,
        "# HELP vllm:request_success_total Successful requests.\n\
         # TYPE vllm:request_success_total counter\n\
         vllm:request_success_total{engine=\"0\"} 12.0\n\
         process_open_fds 64\n",
    )
    .await;
    let (d_fail_url, d_fail) = mock_worker(StatusCode::INTERNAL_SERVER_ERROR, "boom").await;
    let (slow_url, slow) = spawn(Router::new().route(
        "/metrics",
        get(|| async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            "slow_metric 1\n"
        }),
    ))
    .await;

    let config = RouterConfig {
        mode: RoutingMode::VllmPrefillDecode {
            prefill_urls: vec![(p1_url.clone(), None)],
            decode_urls: vec![d1_url.clone(), d_fail_url.clone()],
            prefill_policy: None,
            decode_policy: None,
            discovery_address: None,
        },
        ..RouterConfig::default()
    };
    let ctx = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(RouterFactory::create_router(&ctx).await.unwrap());
    let app = common::test_app::create_test_app_with_context(router, ctx, &config);

    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);

    let (status, ct, body) = get_text(&app, "/engine_metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct.as_deref(), Some(PROMETHEUS_CONTENT_TYPE));
    assert_eq!(body.matches("# HELP vllm:request_success_total").count(), 1);
    assert_eq!(body.matches("# TYPE vllm:request_success_total").count(), 1);
    assert!(body.contains(&format!(
        "vllm:request_success_total{{engine=\"0\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 12.0"
    )));
    assert!(body.contains(&format!(
        "vllm:request_success_total{{engine=\"0\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 12.0"
    )));
    assert!(body.contains(&format!(
        "process_open_fds{{worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 64"
    )));
    assert!(!body.contains(&d_fail_url));

    let timeout_reg = WorkerRegistry::new();
    timeout_reg.register(Arc::new(BasicWorker::new(slow_url, WorkerType::Decode)));
    assert!(scrape_engine_metrics(
        &timeout_reg,
        &reqwest::Client::new(),
        Duration::from_millis(100)
    )
    .await
    .is_empty());

    let rendered = handle.render();
    assert!(rendered.contains(
        r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="http_status"} 1"#
    ));
    assert!(rendered.contains(
        r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="timeout"} 1"#
    ));

    let auth_cfg = RouterConfig {
        api_key_validation_urls: vec!["http://127.0.0.1:1/validate".into()],
        ..RouterConfig::default()
    };
    let auth_ctx = common::create_test_context(auth_cfg.clone());
    let auth_router: Arc<dyn RouterTrait> =
        Arc::from(RouterFactory::create_router(&auth_ctx).await.unwrap());
    let auth_app = common::test_app::create_test_app_with_context(auth_router, auth_ctx, &auth_cfg);
    assert_eq!(
        get_text(&auth_app, "/workers").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_text(&auth_app, "/engine_metrics").await.0,
        StatusCode::UNAUTHORIZED
    );

    p1.abort();
    d1.abort();
    d_fail.abort();
    slow.abort();
}
