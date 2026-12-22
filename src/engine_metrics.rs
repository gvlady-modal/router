use crate::core::{ConnectionMode, Worker, WorkerRegistry, WorkerType};
use crate::metrics::RouterMetrics;
use futures::stream::{self, StreamExt};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
pub const DEFAULT_SCRAPE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_SCRAPES: usize = 32;
const MAX_WORKER_METRICS_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerMetricsPayload {
    pub worker_addr: String,
    pub engine_type: &'static str,
    pub metrics_text: String,
}

pub fn worker_engine_type(worker_type: &WorkerType) -> &'static str {
    match worker_type {
        WorkerType::Regular => "regular",
        WorkerType::Prefill { .. } => "prefill",
        WorkerType::Decode => "decode",
    }
}

pub async fn scrape_engine_metrics(
    worker_registry: &WorkerRegistry,
    client: &reqwest::Client,
) -> String {
    scrape_engine_metrics_with_timeout(worker_registry, client, DEFAULT_SCRAPE_TIMEOUT).await
}

pub async fn scrape_engine_metrics_with_timeout(
    worker_registry: &WorkerRegistry,
    client: &reqwest::Client,
    per_worker_timeout: Duration,
) -> String {
    let targets = collect_scrape_targets(&worker_registry.get_all());
    if targets.is_empty() {
        return String::new();
    }

    let mut scraped: Vec<(usize, WorkerMetricsPayload)> =
        stream::iter(targets.into_iter().enumerate().map(|(idx, target)| {
            let client = client.clone();
            async move {
                match fetch_worker_metrics(
                    &client,
                    target.worker.as_ref(),
                    &target.worker_addr,
                    per_worker_timeout,
                )
                .await
                {
                    Ok(metrics_text) => Some((
                        idx,
                        WorkerMetricsPayload {
                            worker_addr: target.worker_addr,
                            engine_type: target.engine_type,
                            metrics_text,
                        },
                    )),
                    Err((reason, detail)) => {
                        warn!(
                            worker_addr = %target.worker_addr,
                            engine_type = target.engine_type,
                            reason,
                            error = %detail,
                            "Failed to scrape worker /metrics"
                        );
                        RouterMetrics::record_engine_metrics_scrape_error(
                            target.engine_type,
                            reason,
                        );
                        None
                    }
                }
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_SCRAPES)
        .filter_map(|item| async move { item })
        .collect()
        .await;

    scraped.sort_by_key(|(idx, _)| *idx);
    let payloads: Vec<WorkerMetricsPayload> = scraped.into_iter().map(|(_, p)| p).collect();
    aggregate_engine_metrics(&payloads)
}

struct ScrapeTarget {
    worker_addr: String,
    engine_type: &'static str,
    worker: Arc<dyn Worker>,
}

fn collect_scrape_targets(workers: &[Arc<dyn Worker>]) -> Vec<ScrapeTarget> {
    let mut deduped: BTreeMap<(String, &'static str), Arc<dyn Worker>> = BTreeMap::new();
    for worker in workers {
        let base_url = crate::backend::strip_dp_suffix(worker.base_url())
            .trim_end_matches('/')
            .to_owned();
        let engine_type = worker_engine_type(&worker.worker_type());
        deduped
            .entry((base_url, engine_type))
            .or_insert_with(|| Arc::clone(worker));
    }

    deduped
        .into_iter()
        .map(|((worker_addr, engine_type), worker)| ScrapeTarget {
            worker_addr,
            engine_type,
            worker,
        })
        .collect()
}

async fn fetch_worker_metrics(
    client: &reqwest::Client,
    worker: &dyn Worker,
    worker_addr: &str,
    per_worker_timeout: Duration,
) -> Result<String, (&'static str, String)> {
    if worker.connection_mode() != ConnectionMode::Http
        || (!worker_addr.starts_with("http://") && !worker_addr.starts_with("https://"))
    {
        return Err((
            "unsupported_transport",
            format!("worker does not expose HTTP /metrics ({worker_addr})"),
        ));
    }

    let metrics_url = format!("{worker_addr}/metrics");
    let request = worker.authorize_http_probe(client.get(&metrics_url).timeout(per_worker_timeout));

    let fetch = async move {
        let mut response = crate::otel_http::send_request(request)
            .await
            .map_err(|err| {
                let reason = if err.is_timeout() {
                    "timeout"
                } else {
                    "request_error"
                };
                (reason, err.to_string())
            })?;

        if !response.status().is_success() {
            return Err(("http_status", format!("HTTP {}", response.status())));
        }

        if let Some(len) = response.content_length() {
            if len > MAX_WORKER_METRICS_BYTES as u64 {
                return Err((
                    "body_error",
                    format!("response body exceeds {MAX_WORKER_METRICS_BYTES} bytes ({len})"),
                ));
            }
        }

        let mut bytes = Vec::with_capacity(
            response
                .content_length()
                .map(|len| (len as usize).min(MAX_WORKER_METRICS_BYTES))
                .unwrap_or(0),
        );
        while let Some(chunk) = response.chunk().await.map_err(|err| {
            let reason = if err.is_timeout() {
                "timeout"
            } else {
                "body_error"
            };
            (reason, err.to_string())
        })? {
            if bytes.len().saturating_add(chunk.len()) > MAX_WORKER_METRICS_BYTES {
                return Err((
                    "body_error",
                    format!("response body exceeds {MAX_WORKER_METRICS_BYTES} bytes"),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }

        String::from_utf8(bytes).map_err(|err| ("body_error", err.to_string()))
    };

    tokio::time::timeout(per_worker_timeout, fetch)
        .await
        .map_err(|_| ("timeout", format!("timed out after {per_worker_timeout:?}")))?
}

struct MetricFamilyBlock {
    help: Option<String>,
    metric_type: Option<String>,
    samples: Vec<String>,
}

impl MetricFamilyBlock {
    fn new() -> Self {
        Self {
            help: None,
            metric_type: None,
            samples: Vec::new(),
        }
    }
}

pub fn aggregate_engine_metrics(payloads: &[WorkerMetricsPayload]) -> String {
    let mut families: Vec<MetricFamilyBlock> = Vec::new();
    let mut family_indices: HashMap<String, usize> = HashMap::new();

    for payload in payloads {
        let injected = format!(
            "worker_addr=\"{}\",engine_type=\"{}\"",
            escape_label_value(&payload.worker_addr),
            escape_label_value(payload.engine_type)
        );
        let mut current_family: Option<String> = None;

        for raw_line in payload.metrics_text.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }

            if line.starts_with('#') {
                match parse_metadata_comment(line) {
                    MetadataComment::Help(name) => {
                        let idx = get_or_insert_family(&mut families, &mut family_indices, name);
                        if families[idx].help.is_none() {
                            families[idx].help = Some(line.to_owned());
                        }
                        current_family = Some(name.to_owned());
                    }
                    MetadataComment::Type(name) => {
                        let idx = get_or_insert_family(&mut families, &mut family_indices, name);
                        if families[idx].metric_type.is_none() {
                            families[idx].metric_type = Some(line.to_owned());
                        }
                        current_family = Some(name.to_owned());
                    }
                    MetadataComment::Other => {}
                }
                continue;
            }

            let Some((metric_name, rewritten)) = inject_labels_into_sample(line, &injected) else {
                continue;
            };
            let family_name =
                resolve_family_name(metric_name, current_family.as_deref(), &family_indices);
            let idx = get_or_insert_family(&mut families, &mut family_indices, &family_name);
            families[idx].samples.push(rewritten);
            current_family = Some(family_name);
        }
    }

    let mut out = String::new();
    for family in families {
        if let Some(help) = family.help {
            out.push_str(&help);
            out.push('\n');
        }
        if let Some(metric_type) = family.metric_type {
            out.push_str(&metric_type);
            out.push('\n');
        }
        for sample in family.samples {
            out.push_str(&sample);
            out.push('\n');
        }
    }
    out
}

fn get_or_insert_family(
    families: &mut Vec<MetricFamilyBlock>,
    family_indices: &mut HashMap<String, usize>,
    name: &str,
) -> usize {
    if let Some(&idx) = family_indices.get(name) {
        return idx;
    }
    let idx = families.len();
    families.push(MetricFamilyBlock::new());
    family_indices.insert(name.to_owned(), idx);
    idx
}

enum MetadataComment<'a> {
    Help(&'a str),
    Type(&'a str),
    Other,
}

fn parse_metadata_comment(line: &str) -> MetadataComment<'_> {
    let Some(rest) = line.strip_prefix('#') else {
        return MetadataComment::Other;
    };
    let rest = rest.trim_start_matches([' ', '\t']);
    if let Some(after) = rest.strip_prefix("HELP") {
        if !after.starts_with([' ', '\t']) {
            return MetadataComment::Other;
        }
        let Some(name) = after.split_ascii_whitespace().next() else {
            return MetadataComment::Other;
        };
        if is_valid_metric_name(name) {
            return MetadataComment::Help(name);
        }
    } else if let Some(after) = rest.strip_prefix("TYPE") {
        if !after.starts_with([' ', '\t']) {
            return MetadataComment::Other;
        }
        let mut tokens = after.split_ascii_whitespace();
        let (Some(name), Some(_kind), None) = (tokens.next(), tokens.next(), tokens.next()) else {
            return MetadataComment::Other;
        };
        if is_valid_metric_name(name) {
            return MetadataComment::Type(name);
        }
    }
    MetadataComment::Other
}

fn resolve_family_name(
    metric_name: &str,
    current_family: Option<&str>,
    family_indices: &HashMap<String, usize>,
) -> String {
    if let Some(current) = current_family {
        if sample_belongs_to_family(metric_name, current) {
            return current.to_owned();
        }
    }
    if family_indices.contains_key(metric_name) {
        return metric_name.to_owned();
    }
    for suffix in ["_bucket", "_sum", "_count", "_created", "_info", "_total"] {
        if let Some(stem) = metric_name.strip_suffix(suffix) {
            if family_indices.contains_key(stem) {
                return stem.to_owned();
            }
        }
    }
    metric_name.to_owned()
}

fn sample_belongs_to_family(metric_name: &str, family: &str) -> bool {
    metric_name == family
        || metric_name.strip_prefix(family).is_some_and(|suffix| {
            matches!(
                suffix,
                "_bucket" | "_sum" | "_count" | "_created" | "_info" | "_total"
            )
        })
}

fn inject_labels_into_sample<'a>(
    line: &'a str,
    injected_labels: &str,
) -> Option<(&'a str, String)> {
    let bytes = line.as_bytes();
    if bytes.is_empty() || !is_metric_name_start(bytes[0]) {
        return None;
    }
    let name_end = bytes
        .iter()
        .position(|&b| !is_metric_name_char(b))
        .unwrap_or(bytes.len());
    let metric_name = &line[..name_end];
    let rest = &line[name_end..];
    let trimmed_rest = rest.trim_start_matches([' ', '\t']);

    if let Some(after_open) = trimmed_rest.strip_prefix('{') {
        let close_offset = find_closing_brace(after_open)?;
        let raw_labels = &after_open[..close_offset];
        let after_brace = &after_open[close_offset + 1..];
        if !is_valid_value_and_timestamp(after_brace) {
            return None;
        }
        let merged_labels = merge_label_list(raw_labels, injected_labels)?;
        Some((
            metric_name,
            format!("{metric_name}{{{merged_labels}}}{after_brace}"),
        ))
    } else {
        if !is_valid_value_and_timestamp(rest) {
            return None;
        }
        Some((
            metric_name,
            format!("{metric_name}{{{injected_labels}}}{rest}"),
        ))
    }
}

fn find_closing_brace(s: &str) -> Option<usize> {
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, b) in s.bytes().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            match b {
                b'\\' => escaped = true,
                b'"' => in_quotes = false,
                _ => {}
            }
        } else {
            match b {
                b'"' => in_quotes = true,
                b'}' => return Some(idx),
                _ => {}
            }
        }
    }
    None
}

fn merge_label_list(raw_labels: &str, injected_labels: &str) -> Option<String> {
    let mut kept = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;

    for (idx, b) in raw_labels.bytes().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            match b {
                b'\\' => escaped = true,
                b'"' => in_quotes = false,
                _ => {}
            }
        } else {
            match b {
                b'"' => in_quotes = true,
                b',' => {
                    push_validated_label(&raw_labels[start..idx], &mut kept)?;
                    start = idx + 1;
                }
                _ => {}
            }
        }
    }
    if in_quotes || escaped {
        return None;
    }
    push_validated_label(&raw_labels[start..], &mut kept)?;

    if kept.is_empty() {
        return Some(injected_labels.to_owned());
    }
    let mut out = String::with_capacity(raw_labels.len() + injected_labels.len() + 1);
    for seg in kept {
        out.push_str(seg);
        out.push(',');
    }
    out.push_str(injected_labels);
    Some(out)
}

fn push_validated_label<'a>(segment: &'a str, kept: &mut Vec<&'a str>) -> Option<()> {
    let seg = segment.trim();
    if seg.is_empty() {
        return Some(());
    }
    let (key, val) = seg.split_once('=')?;
    let key = key.trim();
    let val = val.trim();
    if !is_valid_label_name(key) || !is_valid_quoted_label_value(val) {
        return None;
    }
    if key != "worker_addr" && key != "engine_type" {
        kept.push(seg);
    }
    Some(())
}

fn is_valid_metric_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && is_metric_name_start(bytes[0])
        && bytes[1..].iter().all(|&b| is_metric_name_char(b))
}

fn is_metric_name_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b == b':'
}

fn is_metric_name_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b':'
}

fn is_valid_label_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_valid_quoted_label_value(val: &str) -> bool {
    let bytes = val.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'"' || bytes[bytes.len() - 1] != b'"' {
        return false;
    }
    let mut escaped = false;
    for &b in &bytes[1..bytes.len() - 1] {
        if escaped {
            escaped = false;
            continue;
        }
        match b {
            b'\\' => escaped = true,
            b'"' => return false,
            _ => {}
        }
    }
    !escaped
}

fn is_valid_value_and_timestamp(after: &str) -> bool {
    if !after.starts_with([' ', '\t']) {
        return false;
    }
    let mut tokens = after.split_ascii_whitespace();
    let Some(value) = tokens.next() else {
        return false;
    };
    if value.parse::<f64>().is_err() {
        return false;
    }
    match (tokens.next(), tokens.next()) {
        (None, _) => true,
        (Some(ts), None) => ts.parse::<i64>().is_ok(),
        (Some(_), Some(_)) => false,
    }
}

fn escape_label_value(value: &str) -> Cow<'_, str> {
    if !value.contains(['\\', '"', '\n']) {
        return Cow::Borrowed(value);
    }
    let mut escaped = String::with_capacity(value.len() + 4);
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            _ => escaped.push(ch),
        }
    }
    Cow::Owned(escaped)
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
    fn injects_labels_preserving_existing_vllm_labels_and_colons() {
        let payloads = vec![WorkerMetricsPayload {
            worker_addr: "http://10.0.0.1:8000".into(),
            engine_type: "prefill",
            metrics_text:
                r#"# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="meta-llama/Llama-3.1-8B"} 4.0
vllm:num_requests_running{engine="1",model_name="meta-llama/Llama-3.1-8B"} 2.0
"#
                .into(),
        }];

        let out = aggregate_engine_metrics(&payloads);
        let expected = "\
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine=\"0\",model_name=\"meta-llama/Llama-3.1-8B\",worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 4.0
vllm:num_requests_running{engine=\"1\",model_name=\"meta-llama/Llama-3.1-8B\",worker_addr=\"http://10.0.0.1:8000\",engine_type=\"prefill\"} 2.0
";
        assert_eq!(out, expected);
    }

    #[test]
    fn injects_labels_for_unlabeled_empty_braces_trailing_comma_and_timestamp() {
        let payloads = vec![WorkerMetricsPayload {
            worker_addr: "http://w1:8000".into(),
            engine_type: "regular",
            metrics_text: "\
up 1
metric_ts 42 1700000000000
empty_braces{} 3.5
trailing_comma{engine=\"0\",} +Inf
tab_sep\tNaN
"
            .into(),
        }];

        let out = aggregate_engine_metrics(&payloads);
        assert_eq!(
            out,
            "\
up{worker_addr=\"http://w1:8000\",engine_type=\"regular\"} 1
metric_ts{worker_addr=\"http://w1:8000\",engine_type=\"regular\"} 42 1700000000000
empty_braces{worker_addr=\"http://w1:8000\",engine_type=\"regular\"} 3.5
trailing_comma{engine=\"0\",worker_addr=\"http://w1:8000\",engine_type=\"regular\"} +Inf
tab_sep{worker_addr=\"http://w1:8000\",engine_type=\"regular\"}\tNaN
"
        );
    }

    #[test]
    fn handles_special_chars_in_existing_and_injected_labels() {
        let payloads = vec![WorkerMetricsPayload {
            worker_addr: "http://w\"1\\a\nb:8000".into(),
            engine_type: "decode",
            metrics_text: r#"vllm:info{desc="a,b}c \"hi\" \\",engine="0"} 1.0
custom{worker_addr="old",engine="0",engine_type="regular"} 9
"#
            .into(),
        }];

        let out = aggregate_engine_metrics(&payloads);
        assert_eq!(
            out,
            concat!(
                r#"vllm:info{desc="a,b}c \"hi\" \\",engine="0",worker_addr="http://w\"1\\a\nb:8000",engine_type="decode"} 1.0"#,
                "\n",
                r#"custom{engine="0",worker_addr="http://w\"1\\a\nb:8000",engine_type="decode"} 9"#,
                "\n",
            )
        );
    }

    #[test]
    fn deduplicates_help_and_type_and_groups_without_merging_values() {
        let payloads = vec![
            WorkerMetricsPayload {
                worker_addr: "http://p1:8001".into(),
                engine_type: "prefill",
                metrics_text:
                    r#"# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="stop"} 10.0
# HELP vllm:e2e_request_latency_seconds Histogram of e2e request latency.
# TYPE vllm:e2e_request_latency_seconds histogram
vllm:e2e_request_latency_seconds_bucket{engine="0",le="0.5"} 3.0
vllm:e2e_request_latency_seconds_bucket{engine="0",le="+Inf"} 10.0
vllm:e2e_request_latency_seconds_sum{engine="0"} 2.5
vllm:e2e_request_latency_seconds_count{engine="0"} 10.0
"#
                    .into(),
            },
            WorkerMetricsPayload {
                worker_addr: "http://d1:8002".into(),
                engine_type: "decode",
                metrics_text:
                    r#"# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="stop",lora="adapter1"} 10.0
# HELP vllm:e2e_request_latency_seconds Histogram of e2e request latency.
# TYPE vllm:e2e_request_latency_seconds histogram
vllm:e2e_request_latency_seconds_bucket{engine="0",le="0.5"} 1.0
vllm:e2e_request_latency_seconds_bucket{engine="0",le="+Inf"} 10.0
vllm:e2e_request_latency_seconds_sum{engine="0"} 8.0
vllm:e2e_request_latency_seconds_count{engine="0"} 10.0
# HELP decode_only_gauge Decode specific metric.
# TYPE decode_only_gauge gauge
decode_only_gauge 7
"#
                    .into(),
            },
        ];

        let out = aggregate_engine_metrics(&payloads);
        let expected = "\
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine=\"0\",finished_reason=\"stop\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 10.0
vllm:request_success_total{engine=\"0\",finished_reason=\"stop\",lora=\"adapter1\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 10.0
# HELP vllm:e2e_request_latency_seconds Histogram of e2e request latency.
# TYPE vllm:e2e_request_latency_seconds histogram
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"0.5\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 3.0
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"+Inf\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 10.0
vllm:e2e_request_latency_seconds_sum{engine=\"0\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 2.5
vllm:e2e_request_latency_seconds_count{engine=\"0\",worker_addr=\"http://p1:8001\",engine_type=\"prefill\"} 10.0
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"0.5\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 1.0
vllm:e2e_request_latency_seconds_bucket{engine=\"0\",le=\"+Inf\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 10.0
vllm:e2e_request_latency_seconds_sum{engine=\"0\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 8.0
vllm:e2e_request_latency_seconds_count{engine=\"0\",worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 10.0
# HELP decode_only_gauge Decode specific metric.
# TYPE decode_only_gauge gauge
decode_only_gauge{worker_addr=\"http://d1:8002\",engine_type=\"decode\"} 7
";
        assert_eq!(out, expected);
        assert_eq!(out.matches("# HELP vllm:request_success_total").count(), 1);
        assert_eq!(out.matches("# TYPE vllm:request_success_total").count(), 1);
        assert_eq!(
            out.matches("# HELP vllm:e2e_request_latency_seconds")
                .count(),
            1
        );
        assert_eq!(
            out.matches("# TYPE vllm:e2e_request_latency_seconds")
                .count(),
            1
        );
    }

    #[test]
    fn fills_missing_help_from_later_worker_and_skips_invalid_lines_and_eof() {
        let payloads = vec![
            WorkerMetricsPayload {
                worker_addr: "http://w1:8000".into(),
                engine_type: "regular",
                metrics_text: "\
# TYPE shared_metric gauge
shared_metric 1
invalid metrics text
unclosed{a=\"1\" 2
bad_label{a=1} 2
# random comment
# EOF
"
                .into(),
            },
            WorkerMetricsPayload {
                worker_addr: "http://w2:8000".into(),
                engine_type: "regular",
                metrics_text: "\
# HELP shared_metric Filled from worker 2
# TYPE shared_metric gauge
shared_metric 2
# EOF
"
                .into(),
            },
        ];

        let out = aggregate_engine_metrics(&payloads);
        assert_eq!(
            out,
            "\
# HELP shared_metric Filled from worker 2
# TYPE shared_metric gauge
shared_metric{worker_addr=\"http://w1:8000\",engine_type=\"regular\"} 1
shared_metric{worker_addr=\"http://w2:8000\",engine_type=\"regular\"} 2
"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deduplicates_dp_workers_and_counts_timeout_and_grpc_failures() {
        let scrapes = Arc::new(AtomicUsize::new(0));
        let scrapes_fast = Arc::clone(&scrapes);

        let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_url = format!("http://{}", fast_listener.local_addr().unwrap());
        let fast_server = tokio::spawn(async move {
            axum::serve(
                fast_listener,
                Router::new().route(
                    "/metrics",
                    get(move || {
                        scrapes_fast.fetch_add(1, Ordering::Relaxed);
                        async {
                            "# HELP vllm:num_requests_running Running\n\
                             # TYPE vllm:num_requests_running gauge\n\
                             vllm:num_requests_running{engine=\"0\"} 1\n\
                             vllm:num_requests_running{engine=\"1\"} 2\n"
                        }
                    }),
                ),
            )
            .await
            .unwrap();
        });

        let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("http://{}", slow_listener.local_addr().unwrap());
        let slow_server = tokio::spawn(async move {
            axum::serve(
                slow_listener,
                Router::new().route(
                    "/metrics",
                    get(|| async {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        "vllm:num_requests_running{engine=\"0\"} 99\n"
                    }),
                ),
            )
            .await
            .unwrap();
        });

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

        let client = reqwest::Client::new();
        let body =
            scrape_engine_metrics_with_timeout(&registry, &client, Duration::from_millis(100))
                .await;

        assert_eq!(scrapes.load(Ordering::Relaxed), 1);
        assert!(body.contains(&format!(
            "vllm:num_requests_running{{engine=\"0\",worker_addr=\"{fast_url}\",engine_type=\"prefill\"}} 1"
        )));
        assert!(body.contains(&format!(
            "vllm:num_requests_running{{engine=\"1\",worker_addr=\"{fast_url}\",engine_type=\"prefill\"}} 2"
        )));
        assert!(!body.contains("99"));

        let router_metrics = handle.render();
        assert!(
            router_metrics.lines().any(|line| {
                line == r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="decode",reason="timeout"} 1"#
            }),
            "{router_metrics}"
        );
        assert!(
            router_metrics.lines().any(|line| {
                line == r#"vllm_router_engine_metrics_scrape_errors_total{engine_type="regular",reason="unsupported_transport"} 1"#
            }),
            "{router_metrics}"
        );

        fast_server.abort();
        slow_server.abort();
    }
}
