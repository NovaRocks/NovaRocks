// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use axum::http::{HeaderMap, HeaderValue, header};
use novarocks_node_management::metrics_encoding::{MetricsFormat, VARY_ACCEPT};
use prometheus::proto::MetricFamily;
use prometheus::{
    HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};

fn negotiate(accept: &[&str], response_type: Option<&str>) -> Option<MetricsFormat> {
    let mut headers = HeaderMap::new();
    for field in accept {
        headers.append(header::ACCEPT, HeaderValue::from_str(field).unwrap());
    }
    MetricsFormat::negotiate(&headers, response_type)
}

#[test]
fn metrics_format_negotiates_accept_precedence_and_json_override() {
    use MetricsFormat::{Json, OpenMetrics, Prometheus};

    let cases: &[(&[&str], Option<MetricsFormat>)] = &[
        (&[], Some(OpenMetrics)),
        (&["*/*"], Some(OpenMetrics)),
        (&["text/*, */*"], Some(Prometheus)),
        (
            &["text/plain; version=0.0.4, application/openmetrics-text; version=1.0.0"],
            Some(OpenMetrics),
        ),
        (&["text/plain; version=0.0.4"], Some(Prometheus)),
        (
            &["APPLICATION/OPENMETRICS-TEXT; VERSION=\"1.0.0\"; charset=UTF-8"],
            Some(OpenMetrics),
        ),
        (
            &[
                "application/openmetrics-text;q=0.4",
                "text/plain;version=0.0.4;q=0.8",
            ],
            Some(Prometheus),
        ),
        (
            &["application/openmetrics-text;q=0, */*;q=1"],
            Some(Prometheus),
        ),
        (
            &["application/openmetrics-text;q=0.9, application/openmetrics-text;version=1.0.0;q=0"],
            None,
        ),
        (
            &["application/openmetrics-text;version=0.0.1, text/plain;version=1.0.0"],
            None,
        ),
        (&["application/json"], None),
        (&["*/*;q=0"], None),
        (&["application/json;detail=\"a,text/plain\""], None),
    ];
    for (accept, expected) in cases {
        assert_eq!(negotiate(accept, None), *expected, "{accept:?}");
    }

    assert_eq!(negotiate(&["*/*;q=0"], Some("jSoN")), Some(Json));
    assert_eq!(VARY_ACCEPT, "Accept");
    assert_eq!(
        OpenMetrics.content_type(),
        "application/openmetrics-text; version=1.0.0; charset=utf-8"
    );
    assert_eq!(Prometheus.content_type(), "text/plain; version=0.0.4");
    assert_eq!(Json.content_type(), "application/json");
}

#[test]
fn metrics_format_accepts_prometheus_3_5_default_scrape_header() {
    // The default protocol ordering and weights from Prometheus v3.5.0
    // config/config.go and scrape/scrape.go::acceptHeader.
    let header = concat!(
        "application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.6,",
        "application/openmetrics-text;version=0.0.1;q=0.5,",
        "text/plain;version=1.0.0;escaping=allow-utf-8;q=0.4,",
        "text/plain;version=0.0.4;q=0.3,*/*;q=0.2",
    );
    assert_eq!(negotiate(&[header], None), Some(MetricsFormat::OpenMetrics));
}

fn gather_examples() -> Vec<MetricFamily> {
    let registry = Registry::new();
    let writer = IntCounterVec::new(
        Opts::new(
            "writer_totals",
            "Actual \"writer\" rows\\output\nsecond line.",
        ),
        &["unit"],
    )
    .unwrap();
    writer.with_label_values(&["rows\"\\\n雪"]).inc_by(12);
    registry.register(Box::new(writer)).unwrap();

    let rejected = IntCounter::new("rejected_total", "Rejected requests.").unwrap();
    rejected.inc_by(2);
    registry.register(Box::new(rejected)).unwrap();

    let active = IntGauge::new("active", "Active requests.").unwrap();
    active.set(5);
    registry.register(Box::new(active)).unwrap();

    let duration = HistogramVec::new(
        HistogramOpts::new("request_seconds", "Request duration.").buckets(vec![0.25, 1.0]),
        &["endpoint"],
    )
    .unwrap();
    let query = duration.with_label_values(&["query"]);
    for seconds in [0.2, 0.8, 2.0] {
        query.observe(seconds);
    }
    registry.register(Box::new(duration)).unwrap();
    registry.gather()
}

#[test]
fn metrics_encoding_writes_openmetrics_family_names_and_cumulative_samples() {
    let output = MetricsFormat::OpenMetrics
        .encode_text(&gather_examples())
        .unwrap();
    assert_eq!(
        String::from_utf8(output).unwrap(),
        r#"# TYPE active gauge
# HELP active Active requests.
active 5
# TYPE rejected counter
# HELP rejected Rejected requests.
rejected_total 2
# TYPE request_seconds histogram
# HELP request_seconds Request duration.
request_seconds_bucket{endpoint="query",le="0.25"} 1
request_seconds_bucket{endpoint="query",le="1.0"} 2
request_seconds_bucket{endpoint="query",le="+Inf"} 3
request_seconds_count{endpoint="query"} 3
request_seconds_sum{endpoint="query"} 3
# TYPE writer_totals counter
# HELP writer_totals Actual \"writer\" rows\\output\nsecond line.
writer_totals_total{unit="rows\"\\\n雪"} 12
# EOF
"#
    );
}

#[test]
fn metrics_encoding_keeps_legacy_sample_names_and_format() {
    let output = MetricsFormat::Prometheus
        .encode_text(&gather_examples())
        .unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(
        output
            .lines()
            .any(|line| line == "# TYPE rejected_total counter")
    );
    assert!(output.lines().any(|line| line == "rejected_total 2"));
    assert!(
        output
            .lines()
            .any(|line| line == r#"writer_totals{unit="rows\"\\\n雪"} 12"#),
    );
    assert!(
        output
            .lines()
            .any(|line| line == r#"request_seconds_bucket{endpoint="query",le="+Inf"} 3"#),
    );
    assert!(!output.contains("writer_totals_total"));
    assert!(!output.contains("# EOF"));
}
