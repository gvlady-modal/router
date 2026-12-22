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

    let futs: Vec<_> = targets
        .into_iter()
        .map(|((addr, engine_type), worker)| async move {
            match fetch_worker_metrics(client, worker.as_ref(), &addr, timeout).await {
                Ok(metrics_text) => Some(WorkerMetricsPayload {
                    worker_addr: addr,
                    engine_type,
                    metrics_text,
                }),
                Err((reason, error)) => {
                    warn!(worker_addr = %addr, engine_type, reason, %error, "Failed to scrape worker /metrics");
                    RouterMetrics::record_engine_metrics_scrape_error(engine_type, reason);
                    None
                }
            }
        })
        .collect();

    let payloads: Vec<_> = stream::iter(futs)
        .buffered(MAX_CONCURRENT_SCRAPES)
        .filter_map(ready)
        .collect()
        .await;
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
    let resp = crate::otel_http::send_request(req)
        .await
        .map_err(|e| (reason(&e, "request_error"), e.to_string()))?;
    if !resp.status().is_success() {
        return Err(("http_status", format!("HTTP {}", resp.status())));
    }
    resp.text()
        .await
        .map_err(|e| (reason(&e, "body_error"), e.to_string()))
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
                    (Some("HELP"), Some(name)) => {
                        family_mut(&mut families, &mut index, name)
                            .help
                            .get_or_insert_with(|| line.to_owned());
                        current = Some(name.to_owned());
                    }
                    (Some("TYPE"), Some(name)) if parts.next().is_some() => {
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
    let split = line.find(['{', ' ', '\t'])?;
    let metric = &line[..split];
    if metric.is_empty() {
        return None;
    }

    let rest = &line[split..];
    if let Some(after_open) = rest.strip_prefix('{') {
        let close = find_closing_brace(after_open)?;
        let after_brace = &after_open[close + 1..];
        if !after_brace.starts_with([' ', '\t']) {
            return None;
        }
        let existing = after_open[..close].trim().trim_end_matches(',').trim();
        let rewritten = if existing.is_empty() {
            format!("{metric}{{{injected}}}{after_brace}")
        } else {
            format!("{metric}{{{existing},{injected}}}{after_brace}")
        };
        Some((metric, rewritten))
    } else {
        Some((metric, format!("{metric}{{{injected}}}{rest}")))
    }
}

fn find_closing_brace(s: &str) -> Option<usize> {
    let (mut in_quotes, mut escaped) = (false, false);
    for (idx, b) in s.bytes().enumerate() {
        if escaped {
            escaped = false;
        } else if in_quotes {
            escaped = b == b'\\';
            in_quotes = b != b'"';
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b'}' {
            return Some(idx);
        }
    }
    None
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

    #[test]
    fn injects_labels_and_preserves_existing() {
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
                "unclosed{a=\"1\" 2\n# EOF\n",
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
}
