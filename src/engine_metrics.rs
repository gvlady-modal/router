use crate::core::{ConnectionMode, Worker, WorkerRegistry, WorkerType};
use crate::metrics::RouterMetrics;
use futures::stream::{self, StreamExt};
use std::collections::{BTreeMap, HashMap};
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
pub const DEFAULT_SCRAPE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_SCRAPES: usize = 32;
const FAMILY_SUFFIXES: &[&str] = &["_bucket", "_sum", "_count", "_created", "_info", "_total"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerMetricsPayload {
    pub worker_addr: String,
    pub engine_type: &'static str,
    pub metrics_text: String,
}

pub async fn scrape_engine_metrics(
    worker_registry: &WorkerRegistry,
    client: &reqwest::Client,
    timeout: Duration,
) -> String {
    let mut targets: BTreeMap<(String, &'static str), Arc<dyn Worker>> = BTreeMap::new();
    for worker in worker_registry.get_all() {
        let addr = crate::backend::strip_dp_suffix(worker.base_url())
            .trim_end_matches('/')
            .to_owned();
        let engine_type = match worker.worker_type() {
            WorkerType::Regular => "regular",
            WorkerType::Prefill { .. } => "prefill",
            WorkerType::Decode => "decode",
        };
        targets.entry((addr, engine_type)).or_insert(worker);
    }
    if targets.is_empty() {
        return String::new();
    }

    let futs: Vec<_> = targets
        .into_iter()
        .enumerate()
        .map(|(idx, ((addr, engine_type), worker))| async move {
            match fetch_worker_metrics(client, worker.as_ref(), &addr, timeout).await {
                Ok(metrics_text) => Some((
                    idx,
                    WorkerMetricsPayload {
                        worker_addr: addr,
                        engine_type,
                        metrics_text,
                    },
                )),
                Err((reason, error)) => {
                    warn!(worker_addr = %addr, engine_type, reason, %error, "Failed to scrape worker /metrics");
                    RouterMetrics::record_engine_metrics_scrape_error(engine_type, reason);
                    None
                }
            }
        })
        .collect();

    let mut scraped: Vec<_> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_SCRAPES)
        .filter_map(ready)
        .collect()
        .await;
    scraped.sort_by_key(|(idx, _)| *idx);

    let payloads: Vec<_> = scraped.into_iter().map(|(_, p)| p).collect();
    aggregate_engine_metrics(&payloads)
}

async fn fetch_worker_metrics(
    client: &reqwest::Client,
    worker: &dyn Worker,
    addr: &str,
    timeout: Duration,
) -> Result<String, (&'static str, String)> {
    if worker.connection_mode() != ConnectionMode::Http
        || (!addr.starts_with("http://") && !addr.starts_with("https://"))
    {
        return Err(("unsupported_transport", format!("non-HTTP worker {addr}")));
    }

    let req = worker.authorize_http_probe(client.get(format!("{addr}/metrics")).timeout(timeout));
    let reason = |e: &reqwest::Error, fallback| if e.is_timeout() { "timeout" } else { fallback };
    tokio::time::timeout(timeout, async {
        let resp = crate::otel_http::send_request(req)
            .await
            .map_err(|e| (reason(&e, "request_error"), e.to_string()))?;
        if !resp.status().is_success() {
            return Err(("http_status", format!("HTTP {}", resp.status())));
        }
        resp.text()
            .await
            .map_err(|e| (reason(&e, "body_error"), e.to_string()))
    })
    .await
    .map_err(|_| ("timeout", format!("timed out after {timeout:?}")))?
}

#[derive(Default)]
struct Family {
    help: Option<String>,
    metric_type: Option<String>,
    samples: Vec<String>,
}

pub fn aggregate_engine_metrics(payloads: &[WorkerMetricsPayload]) -> String {
    let mut families: Vec<Family> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();

    for payload in payloads {
        let injected = format!(
            "worker_addr=\"{}\",engine_type=\"{}\"",
            escape_label(&payload.worker_addr),
            escape_label(payload.engine_type)
        );
        let mut current: Option<String> = None;

        for line in payload
            .metrics_text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
        {
            if let Some(comment) = line.strip_prefix('#') {
                let mut parts = comment.split_ascii_whitespace();
                match (parts.next(), parts.next()) {
                    (Some("HELP"), Some(name)) if is_metric_name(name) => {
                        family_mut(&mut families, &mut index, name)
                            .help
                            .get_or_insert_with(|| line.to_owned());
                        current = Some(name.to_owned());
                    }
                    (Some("TYPE"), Some(name))
                        if is_metric_name(name)
                            && parts.next().is_some()
                            && parts.next().is_none() =>
                    {
                        family_mut(&mut families, &mut index, name)
                            .metric_type
                            .get_or_insert_with(|| line.to_owned());
                        current = Some(name.to_owned());
                    }
                    _ => {}
                }
                continue;
            }

            let Some((metric, rewritten)) = inject_labels(line, &injected) else {
                continue;
            };
            let fam = resolve_family(metric, current.as_deref(), &index).to_owned();
            family_mut(&mut families, &mut index, &fam)
                .samples
                .push(rewritten);
            current = Some(fam);
        }
    }

    let mut out = String::new();
    for f in families {
        for line in f.help.iter().chain(&f.metric_type).chain(&f.samples) {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

fn family_mut<'a>(
    families: &'a mut Vec<Family>,
    index: &mut HashMap<String, usize>,
    name: &str,
) -> &'a mut Family {
    let idx = *index.entry(name.to_owned()).or_insert_with(|| {
        families.push(Family::default());
        families.len() - 1
    });
    &mut families[idx]
}

fn resolve_family<'a>(
    metric: &'a str,
    current: Option<&'a str>,
    index: &HashMap<String, usize>,
) -> &'a str {
    if let Some(cur) = current {
        if metric == cur
            || metric
                .strip_prefix(cur)
                .is_some_and(|s| FAMILY_SUFFIXES.contains(&s))
        {
            return cur;
        }
    }
    if index.contains_key(metric) {
        return metric;
    }
    FAMILY_SUFFIXES
        .iter()
        .find_map(|s| {
            metric
                .strip_suffix(s)
                .filter(|stem| index.contains_key(*stem))
        })
        .unwrap_or(metric)
}

fn inject_labels<'a>(line: &'a str, injected: &str) -> Option<(&'a str, String)> {
    let name_end =
        line.find(|c: char| !matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | ':'))?;
    let metric = &line[..name_end];
    if !is_metric_name(metric) {
        return None;
    }

    let rest = &line[name_end..];
    if let Some(after_open) = rest.trim_start_matches([' ', '\t']).strip_prefix('{') {
        let (kept, after_brace) = parse_labels(after_open)?;
        if !has_valid_value(after_brace) {
            return None;
        }
        let labels = if kept.is_empty() {
            injected.to_owned()
        } else {
            format!("{kept},{injected}")
        };
        Some((metric, format!("{metric}{{{labels}}}{after_brace}")))
    } else {
        has_valid_value(rest).then(|| (metric, format!("{metric}{{{injected}}}{rest}")))
    }
}

fn parse_labels(after_open: &str) -> Option<(String, &str)> {
    let mut kept = Vec::new();
    let (mut start, mut in_quotes, mut escaped) = (0, false, false);
    for (idx, b) in after_open.bytes().enumerate() {
        if escaped {
            escaped = false;
        } else if in_quotes {
            escaped = b == b'\\';
            in_quotes = b != b'"';
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b',' || b == b'}' {
            let seg = after_open[start..idx].trim();
            if !seg.is_empty() {
                let (k, v) = seg.split_once('=')?;
                let (k, v) = (k.trim(), v.trim());
                if !is_label_name(k) || v.len() < 2 || !v.starts_with('"') || !v.ends_with('"') {
                    return None;
                }
                if k != "worker_addr" && k != "engine_type" {
                    kept.push(seg);
                }
            }
            if b == b'}' {
                return Some((kept.join(","), &after_open[idx + 1..]));
            }
            start = idx + 1;
        }
    }
    None
}

fn is_metric_name(s: &str) -> bool {
    !s.is_empty()
        && !s.as_bytes()[0].is_ascii_digit()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b':')
}

fn is_label_name(s: &str) -> bool {
    !s.is_empty()
        && !s.as_bytes()[0].is_ascii_digit()
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn has_valid_value(after: &str) -> bool {
    let mut parts = after.split_ascii_whitespace();
    after.starts_with([' ', '\t'])
        && parts.next().is_some_and(|v| v.parse::<f64>().is_ok())
        && parts.next().is_none_or(|ts| ts.parse::<i64>().is_ok())
        && parts.next().is_none()
}

fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(all(test, feature = "cpu", feature = "ready"))]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::core::{BasicWorker, DPAwareWorker};
    use axum::{routing::get, Router};
    use metrics_exporter_prometheus::PrometheusBuilder;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    #[test]
    fn injects_labels_and_handles_edge_cases() {
        let out = aggregate_engine_metrics(&[WorkerMetricsPayload {
            worker_addr: "http://10.0.0.1:8000".into(),
            engine_type: "prefill",
            metrics_text: concat!(
                "# HELP vllm:num_requests_running Running.\n",
                "# TYPE vllm:num_requests_running gauge\n",
                "vllm:num_requests_running{engine=\"0\",model_name=\"llama\"} 4.0\n",
                "up 1\n",
                "with_ts 42 1700000000000\n",
                "empty_braces{} 3.5\n",
                "trailing{engine=\"0\",} +Inf\n",
                r#"quoted{desc="a,b}c \"hi\" \\",engine="0"} 1.0"#,
                "\n",
                "collision{worker_addr=\"stale\",engine=\"0\",engine_type=\"regular\"} 9\n",
                "bad line\nunclosed{a=\"1\" 2\nbad_label{a=1} 2\n# EOF\n",
            )
            .into(),
        }]);

        assert_eq!(
            out,
            concat!(
                "# HELP vllm:num_requests_running Running.\n",
                "# TYPE vllm:num_requests_running gauge\n",
                "vllm:num_requests_running{engine=\"0\",model_name=\"llama\",worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 4.0\n",
                "up{worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 1\n",
                "with_ts{worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 42 1700000000000\n",
                "empty_braces{worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 3.5\n",
                "trailing{engine=\"0\",worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} +Inf\n",
                r#"quoted{desc="a,b}c \"hi\" \\",engine="0",worker_addr="http://10.0.0.1:8000",engine_type="prefill"} 1.0"#,
                "\n",
                "collision{engine=\"0\",worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 9\n",
            )
        );
        assert_eq!(escape_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[test]
    fn deduplicates_help_and_type_without_merging_values() {
        let out = aggregate_engine_metrics(&[
            WorkerMetricsPayload {
                worker_addr: "http://p1:8001".into(),
                engine_type: "prefill",
                metrics_text: concat!(
                    "# TYPE vllm:request_success_total counter\n",
                    "vllm:request_success_total{engine=\"0\"} 10.0\n",
                    "# HELP vllm:latency_seconds Latency.\n",
                    "# TYPE vllm:latency_seconds histogram\n",
                    "vllm:latency_seconds_bucket{engine=\"0\",le=\"+Inf\"} 10.0\n",
                    "vllm:latency_seconds_sum{engine=\"0\"} 2.5\n",
                )
                .into(),
            },
            WorkerMetricsPayload {
                worker_addr: "http://d1:8002".into(),
                engine_type: "decode",
                metrics_text: concat!(
                    "# HELP vllm:request_success_total Successful requests.\n",
                    "# TYPE vllm:request_success_total counter\n",
                    "vllm:request_success_total{engine=\"0\",lora=\"a\"} 10.0\n",
                    "# HELP vllm:latency_seconds Latency.\n",
                    "# TYPE vllm:latency_seconds histogram\n",
                    "vllm:latency_seconds_bucket{engine=\"0\",le=\"+Inf\"} 10.0\n",
                    "vllm:latency_seconds_sum{engine=\"0\"} 8.0\n",
                )
                .into(),
            },
        ]);

        assert_eq!(
            out,
            concat!(
                "# HELP vllm:request_success_total Successful requests.\n",
                "# TYPE vllm:request_success_total counter\n",
                "vllm:request_success_total{engine=\"0\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 10.0\n",
                "vllm:request_success_total{engine=\"0\",lora=\"a\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 10.0\n",
                "# HELP vllm:latency_seconds Latency.\n",
                "# TYPE vllm:latency_seconds histogram\n",
                "vllm:latency_seconds_bucket{engine=\"0\",le=\"+Inf\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 10.0\n",
                "vllm:latency_seconds_sum{engine=\"0\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 2.5\n",
                "vllm:latency_seconds_bucket{engine=\"0\",le=\"+Inf\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 10.0\n",
                "vllm:latency_seconds_sum{engine=\"0\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 8.0\n",
            )
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deduplicates_dp_workers_and_counts_timeout_and_non_http_errors() {
        async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
            let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", ln.local_addr().unwrap());
            (
                url,
                tokio::spawn(async move { axum::serve(ln, app).await.unwrap() }),
            )
        }

        let scrapes = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&scrapes);
        let (fast_url, fast) = serve(Router::new().route(
            "/metrics",
            get(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                async { "vllm:num_requests_running{engine=\"0\"} 1\n" }
            }),
        ))
        .await;
        let (slow_url, slow) = serve(Router::new().route(
            "/metrics",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                "vllm:num_requests_running{engine=\"0\"} 99\n"
            }),
        ))
        .await;

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = ::metrics::set_default_local_recorder(&recorder);

        let registry = WorkerRegistry::new();
        for rank in 0..2 {
            registry.register(Arc::new(DPAwareWorker::new(
                fast_url.clone(),
                rank,
                2,
                WorkerType::Prefill {
                    bootstrap_port: None,
                },
            )));
        }
        registry.register(Arc::new(BasicWorker::new(slow_url, WorkerType::Decode)));
        registry.register(Arc::new(BasicWorker::new(
            "grpc://127.0.0.1:50051".into(),
            WorkerType::Regular,
        )));

        let body = scrape_engine_metrics(
            &registry,
            &reqwest::Client::new(),
            Duration::from_millis(100),
        )
        .await;

        assert_eq!(scrapes.load(Ordering::Relaxed), 1);
        assert_eq!(
            body,
            format!("vllm:num_requests_running{{engine=\"0\",worker_addr=\"{fast_url}\",engine_type=\"prefill\"}} 1\n")
        );
        let rendered = handle.render();
        assert!(rendered.contains(
            r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="timeout"} 1"#
        ));
        assert!(rendered.contains(
            r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="regular",reason="unsupported_transport"} 1"#
        ));

        fast.abort();
        slow.abort();
    }
}
