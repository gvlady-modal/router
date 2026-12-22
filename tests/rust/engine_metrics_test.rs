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

async fn build_app(config: &RouterConfig) -> (Router, Arc<AppContext>) {
    let ctx = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(RouterFactory::create_router(&ctx).await.unwrap());
    let app = common::test_app::create_test_app_with_context(router, Arc::clone(&ctx), config);
    (app, ctx)
}

async fn get_text(app: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, HeaderMap, String) {
    let mut req = Request::builder().method("GET").uri(uri);
    if let Some(v) = auth {
        req = req.header(header::AUTHORIZATION, v);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (resp.status(), resp.headers().clone());
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test(flavor = "current_thread")]
async fn pd_aggregates_prefill_and_decode_and_skips_failing_worker() {
    let (p1_url, p1) = mock_worker(
        StatusCode::OK,
        "# HELP vllm:request_success_total Successful requests.\n\
         # TYPE vllm:request_success_total counter\n\
         vllm:request_success_total{engine=\"0\"} 12.0\n\
         vllm:num_requests_running{engine=\"0\"} 3.0\n",
    )
    .await;
    let (d1_url, d1) = mock_worker(
        StatusCode::OK,
        "# HELP vllm:request_success_total Successful requests.\n\
         # TYPE vllm:request_success_total counter\n\
         vllm:request_success_total{engine=\"0\"} 12.0\n\
         vllm:num_requests_running{engine=\"0\"} 5.0\n\
         process_open_fds 64\n",
    )
    .await;
    let (d_fail_url, d_fail) = mock_worker(StatusCode::INTERNAL_SERVER_ERROR, "boom").await;

    let dead_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_dead_url = format!("http://{}", dead_ln.local_addr().unwrap());
    drop(dead_ln);

    let (app, ctx) = build_app(&RouterConfig {
        mode: RoutingMode::VllmPrefillDecode {
            prefill_urls: vec![(p1_url.clone(), None)],
            decode_urls: vec![d1_url.clone(), d_fail_url.clone()],
            prefill_policy: None,
            decode_policy: None,
            discovery_address: None,
        },
        ..RouterConfig::default()
    })
    .await;
    ctx.worker_registry.register(Arc::new(BasicWorker::new(
        p_dead_url.clone(),
        WorkerType::Prefill {
            bootstrap_port: None,
        },
    )));

    let (_, _, workers_body) = get_text(&app, "/workers", None).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&workers_body).unwrap()["total"],
        4
    );

    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);

    let (status, headers, body) = get_text(&app, "/engine_metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(PROMETHEUS_CONTENT_TYPE)
    );
    assert_eq!(body.matches("# HELP vllm:request_success_total").count(), 1);
    assert_eq!(body.matches("# TYPE vllm:request_success_total").count(), 1);
    assert!(body.contains(&format!(
        "vllm:request_success_total{{engine=\"0\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 12.0"
    )));
    assert!(body.contains(&format!(
        "vllm:request_success_total{{engine=\"0\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 12.0"
    )));
    assert!(body.contains(&format!(
        "vllm:num_requests_running{{engine=\"0\",worker_addr=\"{p1_url}\",engine_type=\"prefill\"}} 3.0"
    )));
    assert!(body.contains(&format!(
        "vllm:num_requests_running{{engine=\"0\",worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 5.0"
    )));
    assert!(body.contains(&format!(
        "process_open_fds{{worker_addr=\"{d1_url}\",engine_type=\"decode\"}} 64"
    )));
    assert!(!body.contains(&d_fail_url) && !body.contains(&p_dead_url));

    let rendered = handle.render();
    assert!(rendered.contains(
        r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="http_status"} 1"#
    ));
    assert!(rendered.contains(
        r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="prefill",reason="request_error"} 1"#
    ));

    p1.abort();
    d1.abort();
    d_fail.abort();
}

#[tokio::test]
async fn enforces_admin_auth_and_forwards_worker_api_key() {
    let bearer_ok = |expected: &'static str| {
        move |h: HeaderMap| async move {
            if h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) == Some(expected) {
                (
                    StatusCode::OK,
                    "vllm:kv_cache_usage_perc{engine=\"0\"} 0.4\n",
                )
            } else {
                (StatusCode::UNAUTHORIZED, "")
            }
        }
    };
    let (auth_url, auth) =
        spawn(Router::new().route("/validate", get(bearer_ok("Bearer admin")))).await;
    let (worker_url, worker) = spawn(
        Router::new()
            .route("/health", get(|| async { StatusCode::OK }))
            .route("/metrics", get(bearer_ok("Bearer worker-key"))),
    )
    .await;

    let (app, _) = build_app(&RouterConfig {
        mode: RoutingMode::Regular {
            worker_urls: vec![worker_url.clone()],
        },
        api_key: Some("worker-key".into()),
        api_key_validation_urls: vec![format!("{auth_url}/validate")],
        ..RouterConfig::default()
    })
    .await;

    assert_eq!(
        get_text(&app, "/workers", None).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_text(&app, "/engine_metrics", None).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_text(&app, "/engine_metrics", Some("Bearer wrong"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );

    let (status, _, body) = get_text(&app, "/engine_metrics", Some("Bearer admin")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        format!("vllm:kv_cache_usage_perc{{engine=\"0\",worker_addr=\"{worker_url}\",engine_type=\"regular\"}} 0.4\n")
    );

    auth.abort();
    worker.abort();
}

#[tokio::test]
async fn handles_empty_registry_and_scrapes_concurrently() {
    let (app, ctx) = build_app(&RouterConfig::default()).await;

    let (status, _, body) = get_text(&app, "/engine_metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());

    let slow = || async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        "slow_metric 1\n"
    };
    let (w1_url, w1) = spawn(Router::new().route("/metrics", get(slow))).await;
    let (w2_url, w2) = spawn(Router::new().route("/metrics", get(slow))).await;
    ctx.worker_registry.register(Arc::new(BasicWorker::new(
        w1_url.clone(),
        WorkerType::Regular,
    )));
    ctx.worker_registry.register(Arc::new(BasicWorker::new(
        w2_url.clone(),
        WorkerType::Regular,
    )));

    let start = Instant::now();
    let (status, _, body) = get_text(&app, "/engine_metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(start.elapsed() < Duration::from_millis(280));
    assert!(body.contains(&format!("worker_addr=\"{w1_url}\"")));
    assert!(body.contains(&format!("worker_addr=\"{w2_url}\"")));

    w1.abort();
    w2.abort();
}
