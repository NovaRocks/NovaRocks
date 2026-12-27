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

//! HTTP representation of one already gathered role-local metrics snapshot.

use std::collections::HashSet;
use std::fmt;
use std::io::Write;

use axum::http::{HeaderMap, header};
use prometheus::proto::{Metric, MetricFamily, MetricType};
use prometheus::{Encoder, Error, TextEncoder};

pub const VARY_ACCEPT: &str = "Accept";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetricsFormat {
    OpenMetrics,
    Prometheus,
    Json,
}

impl MetricsFormat {
    /// Selects a supported representation before any metrics work is started.
    /// The existing JSON query option takes precedence over Accept.
    pub fn negotiate(headers: &HeaderMap, response_type: Option<&str>) -> Option<Self> {
        if response_type.is_some_and(|value| value.eq_ignore_ascii_case("json")) {
            return Some(Self::Json);
        }
        if !headers.contains_key(header::ACCEPT) {
            return Some(Self::OpenMetrics);
        }

        // Resolve the most specific matching range for each format first.
        // In particular, an exact q=0 excludes a format accepted by a wildcard.
        let preference = |format| {
            headers
                .get_all(header::ACCEPT)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| split_quoted(value, ','))
                .filter_map(|range| matching_range(range, format))
                .max()
                .filter(|&(_, _, weight)| weight != 0)
                .map(|(media, parameters, weight)| (weight, media, parameters))
        };

        let open_metrics = preference(Self::OpenMetrics);
        let prometheus = preference(Self::Prometheus);
        if open_metrics.is_some() && open_metrics >= prometheus {
            Some(Self::OpenMetrics)
        } else {
            prometheus.map(|_| Self::Prometheus)
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Self::OpenMetrics => "application/openmetrics-text; version=1.0.0; charset=utf-8",
            Self::Prometheus => prometheus::TEXT_FORMAT,
            Self::Json => "application/json",
        }
    }

    /// Renders one snapshot in either text format. JSON remains role-owned.
    pub fn encode_text(self, families: &[MetricFamily]) -> prometheus::Result<Vec<u8>> {
        match self {
            Self::OpenMetrics => encode_open_metrics(families),
            Self::Prometheus => {
                // prometheus 0.13's TextEncoder panics on untyped families.
                if families
                    .iter()
                    .any(|family| family.get_field_type() == MetricType::UNTYPED)
                {
                    return Err(Error::Msg(
                        "Prometheus text encoder does not support untyped metrics".into(),
                    ));
                }
                let mut output = Vec::new();
                TextEncoder::new().encode(families, &mut output)?;
                Ok(output)
            }
            Self::Json => Err(Error::Msg(
                "JSON metrics require the role projection".into(),
            )),
        }
    }
}

fn split_quoted(value: &str, separator: char) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    let mut escaped = false;
    value.split(move |c| {
        if escaped {
            escaped = false;
        } else if c == '\\' && quoted {
            escaped = true;
        } else if c == '"' {
            quoted = !quoted;
        } else if c == separator && !quoted {
            return true;
        }
        false
    })
}

fn matching_range(range: &str, format: MetricsFormat) -> Option<(u8, usize, u16)> {
    let (kind, subtype, version) = match format {
        MetricsFormat::OpenMetrics => ("application", "openmetrics-text", "1.0.0"),
        MetricsFormat::Prometheus => ("text", "plain", "0.0.4"),
        MetricsFormat::Json => return None,
    };
    let mut parts = split_quoted(range, ';');
    let (requested_kind, requested_subtype) = parts.next()?.trim().split_once('/')?;
    let media = match (requested_kind, requested_subtype) {
        ("*", "*") => 0,
        (requested, "*") if requested.eq_ignore_ascii_case(kind) => 1,
        (requested_kind, requested_subtype)
            if requested_kind.eq_ignore_ascii_case(kind)
                && requested_subtype.eq_ignore_ascii_case(subtype) =>
        {
            2
        }
        _ => return None,
    };

    let mut weight = None;
    let mut parameters = 0;
    for part in parts {
        let (key, value) = part.trim().split_once('=')?;
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("q") {
            if weight.is_some() {
                return None;
            }
            weight = Some(parse_weight(value)?);
            continue;
        }

        let value = value
            .strip_prefix('"')
            .and_then(|quoted| quoted.strip_suffix('"'))
            .unwrap_or(value);
        let supported = (key.eq_ignore_ascii_case("version") && value == version)
            || (key.eq_ignore_ascii_case("charset") && value.eq_ignore_ascii_case("utf-8"))
            // The registry's metric and label names already use the legacy ASCII
            // alphabet. All four schemes produce the same names for this input.
            || (format == MetricsFormat::OpenMetrics
                && key.eq_ignore_ascii_case("escaping")
                && matches!(value, "allow-utf-8" | "underscores" | "dots" | "values"));
        if !supported {
            return None;
        }
        parameters += 1;
    }

    Some((media, parameters, weight.unwrap_or(1000)))
}

fn parse_weight(value: &str) -> Option<u16> {
    let (whole, digits) = value.split_once('.').unwrap_or((value, ""));
    if digits.len() > 3 || !digits.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    let fractional = digits
        .bytes()
        .zip([100, 10, 1])
        .map(|(digit, place)| u16::from(digit - b'0') * place)
        .sum();
    match whole {
        "0" => Some(fractional),
        "1" if fractional == 0 => Some(1000),
        _ => None,
    }
}

fn encode_open_metrics(families: &[MetricFamily]) -> prometheus::Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut names = HashSet::new();
    for family in families {
        let original_name = family.get_name();
        let (name, kind, suffixes): (_, _, &[_]) = match family.get_field_type() {
            MetricType::COUNTER => (
                original_name
                    .strip_suffix("_total")
                    .unwrap_or(original_name),
                "counter",
                &["_total", "_created"],
            ),
            MetricType::GAUGE => (original_name, "gauge", &[]),
            MetricType::HISTOGRAM => (
                original_name,
                "histogram",
                &["_bucket", "_sum", "_count", "_created"],
            ),
            MetricType::SUMMARY => (original_name, "summary", &["_sum", "_count", "_created"]),
            MetricType::UNTYPED => (original_name, "unknown", &[]),
        };
        if name.is_empty() || family.get_metric().is_empty() {
            return Err(Error::Msg(format!(
                "Empty OpenMetrics family: {original_name}"
            )));
        }
        for suffix in std::iter::once(&"").chain(suffixes) {
            let reserved = format!("{name}{suffix}");
            if !names.insert(reserved.clone()) {
                return Err(Error::Msg(format!("Clashing OpenMetrics name: {reserved}")));
            }
        }

        writeln!(output, "# TYPE {name} {kind}")?;
        if !family.get_help().is_empty() {
            write!(output, "# HELP {name} ")?;
            write_escaped(&mut output, family.get_help())?;
            output.push(b'\n');
        }

        for metric in family.get_metric() {
            match family.get_field_type() {
                MetricType::COUNTER => write_sample(
                    &mut output,
                    name,
                    "_total",
                    metric,
                    None,
                    Float(metric.get_counter().get_value()),
                )?,
                MetricType::GAUGE => write_sample(
                    &mut output,
                    name,
                    "",
                    metric,
                    None,
                    Float(metric.get_gauge().get_value()),
                )?,
                MetricType::HISTOGRAM => write_histogram(&mut output, name, metric)?,
                MetricType::SUMMARY => write_summary(&mut output, name, metric)?,
                MetricType::UNTYPED => write_sample(
                    &mut output,
                    name,
                    "",
                    metric,
                    None,
                    Float(metric.get_untyped().get_value()),
                )?,
            }
        }
    }
    output.extend_from_slice(b"# EOF\n");
    Ok(output)
}

fn write_histogram(output: &mut Vec<u8>, name: &str, metric: &Metric) -> std::io::Result<()> {
    let histogram = metric.get_histogram();
    let buckets = histogram.get_bucket();
    let count = histogram.get_sample_count();
    for bucket in buckets {
        let bound = canonical_label_number(bucket.get_upper_bound());
        write_sample(
            output,
            name,
            "_bucket",
            metric,
            Some(("le", &bound)),
            bucket.get_cumulative_count(),
        )?;
    }
    if !buckets
        .last()
        .is_some_and(|bucket| bucket.get_upper_bound() == f64::INFINITY)
    {
        write_sample(output, name, "_bucket", metric, Some(("le", "+Inf")), count)?;
    }
    // A sum is a counter in OpenMetrics. A histogram that allows negative
    // observations can still expose its buckets and total via the +Inf bucket.
    let sum = histogram.get_sample_sum();
    let permits_negative = buckets
        .first()
        .is_some_and(|bucket| bucket.get_upper_bound() < 0.0);
    if histogram.has_sample_sum() && sum >= 0.0 && !permits_negative {
        write_sample(output, name, "_count", metric, None, count)?;
        write_sample(output, name, "_sum", metric, None, Float(sum))?;
    }
    Ok(())
}

fn write_summary(output: &mut Vec<u8>, name: &str, metric: &Metric) -> std::io::Result<()> {
    let summary = metric.get_summary();
    for quantile in summary.get_quantile() {
        let rank = canonical_label_number(quantile.get_quantile());
        write_sample(
            output,
            name,
            "",
            metric,
            Some(("quantile", &rank)),
            Float(quantile.get_value()),
        )?;
    }
    if summary.has_sample_count() {
        write_sample(
            output,
            name,
            "_count",
            metric,
            None,
            summary.get_sample_count(),
        )?;
    }
    if summary.has_sample_sum() {
        write_sample(
            output,
            name,
            "_sum",
            metric,
            None,
            Float(summary.get_sample_sum()),
        )?;
    }
    Ok(())
}

fn write_sample(
    output: &mut Vec<u8>,
    name: &str,
    suffix: &str,
    metric: &Metric,
    extra_label: Option<(&str, &str)>,
    value: impl fmt::Display,
) -> std::io::Result<()> {
    write!(output, "{name}{suffix}")?;
    let labels = metric
        .get_label()
        .iter()
        .map(|label| (label.get_name(), label.get_value()))
        .chain(extra_label);
    let mut separator = b'{';
    for (key, value) in labels {
        output.push(separator);
        write!(output, "{key}=\"")?;
        write_escaped(output, value)?;
        output.push(b'"');
        separator = b',';
    }
    if separator == b',' {
        output.push(b'}');
    }
    write!(output, " {value}")?;
    if metric.has_timestamp_ms() {
        let timestamp = metric.get_timestamp_ms();
        let sign = if timestamp < 0 { "-" } else { "" };
        let magnitude = timestamp.unsigned_abs();
        let seconds = magnitude / 1000;
        let milliseconds = magnitude % 1000;
        write!(output, " {sign}{seconds}.{milliseconds:03}")?;
    }
    output.push(b'\n');
    Ok(())
}

fn write_escaped(output: &mut Vec<u8>, value: &str) -> std::io::Result<()> {
    let mut start = 0;
    for (index, matched) in value.match_indices(['\\', '\n', '"']) {
        output.write_all(&value.as_bytes()[start..index])?;
        output.write_all(match matched {
            "\\" => b"\\\\",
            "\n" => b"\\n",
            _ => b"\\\"",
        })?;
        start = index + 1;
    }
    output.write_all(&value.as_bytes()[start..])
}

struct Float(f64);

impl fmt::Display for Float {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == f64::INFINITY {
            formatter.write_str("+Inf")
        } else if self.0 == f64::NEG_INFINITY {
            formatter.write_str("-Inf")
        } else {
            fmt::Display::fmt(&self.0, formatter)
        }
    }
}

fn canonical_label_number(value: f64) -> String {
    if !value.is_finite() {
        return Float(value).to_string();
    }
    // OpenMetrics uses Go-style float labels. Keep an explicit decimal point
    // for fixed integers and use scientific notation outside this range.
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-4..1e6).contains(&magnitude) {
        let scientific = format!("{value:e}");
        if let Some((mantissa, exponent)) = scientific.split_once('e')
            && let Ok(exponent) = exponent.parse::<i16>()
        {
            return format!("{mantissa}e{exponent:+03}");
        }
    }
    if value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        value.to_string()
    }
}
