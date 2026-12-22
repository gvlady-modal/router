#![cfg(all(feature = "cpu", feature = "ready"))]

mod common;

use axum::{
    body::Body,
    http::{header, HeaderMap, Request, StatusCode},
    routing::get,
    Router,
};
use http_body_util::BodyExt;
use metrics_exporter_prometheus::PrometheusBuilder;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use vllm_router_rs::{
    config::{RouterConfig, RoutingMode},
    core::{BasicWorker, WorkerType},
    engine_metrics::PROMETHEUS_CONTENT_TYPE,
    routers::{RouterFactory, RouterTrait},
    server::AppContext,
};

async fn spawn_axum(app: Router) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (url, handle)
}

async fn send_get(app: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, HeaderMap, String) {
    let mut req = Request::builder().method("GET").uri(uri);
    if let Some(auth_val) = auth {
        req = req.header(header::AUTHORIZATION, auth_val);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test(flavor = "current_thread")]
async fn engine_metrics_pd_aggregates_prefill_and_decode_and_skips_failing_worker() {
    let (p1_url, p1_handle) = spawn_axum(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route(
                "/metrics",
                get(|| async {
                    "\
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine=\"0\",finished_reason=\"stop\"} 12.0
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine=\"0\"} 3.0
# HELP vllm:e2e_request_latency_seconds Histogram of e2e request latency.
# TYPE vllm:e2e_request_latency_seconds histogram
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"1.0\"} 10.0
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"+Inf\"} 12.0
vllm:e2e_request_latency_seconds_sum{engine=\"0\"} 4.5
vllm:e2e_request_latency_seconds_count{engine=\"0\"} 12.0
"
                }),
            ),
    )
    .await;

    let (d1_url, d1_handle) = spawn_axum(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route(
                "/metrics",
                get(|| async {
                    "\
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine=\"0\",finished_reason=\"stop\"} 12.0
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine=\"0\"} 5.0
# HELP vllm:e2e_request_latency_seconds Histogram of e2e request latency.
# TYPE vllm:e2e_request_latency_seconds histogram
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"1.0\"} 8.0
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"+Inf\"} 12.0
vllm:e2e_request_latency_seconds_sum{engine=\"0\"} 9.0
vllm:e2e_request_latency_seconds_count{engine=\"0\"} 12.0
# HELP process_open_fds Number of open file descriptors.
# TYPE process_open_fds gauge
process_open_fds 64
"
                }),
            ),
    )
    .await;

    let (d_fail_url, d_fail_handle) = spawn_axum(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route(
                "/metrics",
                get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "scrape failed") }),
            ),
    )
    .await;

    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_dead_url = format!("http://{}", dead_listener.local_addr().unwrap());
    drop(dead_listener);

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

    let app_context: Arc<AppContext> = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(
        RouterFactory::create_router(&app_context)
            .await
            .expect("PD router should initialize"),
    );
    app_context
        .worker_registry
        .register(Arc::new(BasicWorker::new(
            p_dead_url.clone(),
            WorkerType::Prefill {
                bootstrap_port: None,
            },
        )));

    let app = common::test_app::create_test_app_with_context(router, app_context, &config);

    let (workers_status, _, workers_body) = send_get(&app, "/workers", None).await;
    assert_eq!(workers_status, StatusCode::OK);
    let workers_json: serde_json::Value = serde_json::from_str(&workers_body).unwrap();
    assert_eq!(workers_json["total"], 4);

    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);

    let (status, headers, body) = send_get(&app, "/engine_metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(PROMETHEUS_CONTENT_TYPE)
    );

    assert_eq!(body.matches("# HELP vllm:request_success_total").count(), 1);
    assert_eq!(body.matches("# TYPE vllm:request_success_total").count(), 1);
    assert_eq!(body.matches("# HELP vllm:num_requests_running").count(), 1);
    assert_eq!(body.matches("# TYPE vllm:num_requests_running").count(), 1);
    assert_eq!(
        body.matches("# HELP vllm:e2e_request_latency_seconds")
            .count(),
        1
    );
    assert_eq!(
        body.matches("# TYPE vllm:e2e_request_latency_seconds")
            .count(),
        1
    );

    assert!(
        body.contains(&format!(
            "vllm:request_success_total{{engine=\"0\",finished_reason=\"stop\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 12.0"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "vllm:request_success_total{{engine=\"0\",finished_reason=\"stop\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 12.0"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "vllm:num_requests_running{{engine=\"0\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 3.0"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "vllm:num_requests_running{{engine=\"0\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 5.0"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "vllm:e2e_request_latency_seconds_sum{{engine=\"0\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 4.5"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "vllm:e2e_request_latency_seconds_sum{{engine=\"0\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 9.0"
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            "process_open_fds{{worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 64"
        )),
        "{body}"
    );
    assert!(!body.contains(&d_fail_url));
    assert!(!body.contains(&p_dead_url));

    let router_metrics = handle.render();
    assert!(
        router_metrics.lines().any(|line| {
            line == r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="http_status"} 1"#
        }),
        "{router_metrics}"
    );
    assert!(
        router_metrics.lines().any(|line| {
            line == r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="prefill",reason="request_error"} 1"#
        }),
        "{router_metrics}"
    );

    p1_handle.abort();
    d1_handle.abort();
    d_fail_handle.abort();
}

#[tokio::test]
async fn engine_metrics_enforces_same_admin_auth_as_workers_and_forwards_worker_api_key() {
    let (auth_url, auth_handle) = spawn_axum(Router::new().route(
        "/validate",
        get(|headers: HeaderMap| async move {
            if headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                == Some("Bearer admin-secret")
            {
                StatusCode::OK
            } else {
                StatusCode::UNAUTHORIZED
            }
        }),
    ))
    .await;

    let (worker_url, worker_handle) = spawn_axum(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route(
                "/metrics",
                get(|headers: HeaderMap| async move {
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        == Some("Bearer worker-secret")
                    {
                        (
                            StatusCode::OK,
                            "# HELP vllm:kv_cache_usage_perc KV cache usage.\n\
                             # TYPE vllm:kv_cache_usage_perc gauge\n\
                             vllm:kv_cache_usage_perc{engine=\"0\"} 0.42\n",
                        )
                    } else {
                        (StatusCode::UNAUTHORIZED, "missing worker key")
                    }
                }),
            ),
    )
    .await;

    let config = RouterConfig {
        mode: RoutingMode::Regular {
            worker_urls: vec![worker_url.clone()],
        },
        api_key: Some("worker-secret".to_string()),
        api_key_validation_urls: vec![format!("{auth_url}/validate")],
        ..RouterConfig::default()
    };

    let app_context = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(
        RouterFactory::create_router(&app_context)
            .await
            .expect("regular router should initialize"),
    );
    let app = common::test_app::create_test_app_with_context(router, app_context, &config);

    let (workers_unauth, _, _) = send_get(&app, "/workers", None).await;
    let (metrics_unauth, _, _) = send_get(&app, "/engine_metrics", None).await;
    assert_eq!(workers_unauth, StatusCode::UNAUTHORIZED);
    assert_eq!(metrics_unauth, StatusCode::UNAUTHORIZED);

    let (metrics_wrong, _, _) = send_get(&app, "/engine_metrics", Some("Bearer wrong")).await;
    assert_eq!(metrics_wrong, StatusCode::UNAUTHORIZED);

    let (status, _, body) = send_get(&app, "/engine_metrics", Some("Bearer admin-secret")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(&format!(
            "vllm:kv_cache_usage_perc{{engine=\"0\",worker_addr=\"{worker_url}\",engine_type=\"regular\"}} 0.42"
        )),
        "{body}"
    );

    auth_handle.abort();
    worker_handle.abort();
}

#[tokio::test]
async fn engine_metrics_scrapes_workers_concurrently_and_handles_empty_registry() {
    let config = RouterConfig {
        mode: RoutingMode::Regular {
            worker_urls: vec![],
        },
        ..RouterConfig::default()
    };
    let app_context = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(
        RouterFactory::create_router(&app_context)
            .await
            .expect("empty router should initialize"),
    );
    let app =
        common::test_app::create_test_app_with_context(router, Arc::clone(&app_context), &config);

    let (status, headers, body) = send_get(&app, "/engine_metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(PROMETHEUS_CONTENT_TYPE)
    );
    assert!(body.is_empty());

    let (w1_url, w1_handle) = spawn_axum(Router::new().route(
        "/metrics",
        get(|| async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            "slow_metric 1\n"
        }),
    ))
    .await;
    let (w2_url, w2_handle) = spawn_axum(Router::new().route(
        "/metrics",
        get(|| async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            "slow_metric 2\n"
        }),
    ))
    .await;

    app_context
        .worker_registry
        .register(Arc::new(BasicWorker::new(
            w1_url.clone(),
            WorkerType::Regular,
        )));
    app_context
        .worker_registry
        .register(Arc::new(BasicWorker::new(
            w2_url.clone(),
            WorkerType::Regular,
        )));

    let start = Instant::now();
    let (status, _, body) = send_get(&app, "/engine_metrics", None).await;
    let elapsed = start.elapsed();

    assert_eq!(status, StatusCode::OK);
    assert!(
        elapsed < Duration::from_millis(380),
        "expected concurrent worker scrapes, elapsed={elapsed:?}"
    );
    assert!(body.contains(&format!(
        "slow_metric{{worker_addr=\"{w1_url}\",engine_type=\"regular\"}} 1"
    )));
    assert!(body.contains(&format!(
        "slow_metric{{worker_addr=\"{w2_url}\",engine_type=\"regular\"}} 2"
    )));

    w1_handle.abort();
    w2_handle.abort();
}
