#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the original distributed-writer HTTP captures with prometheus-client 0.22.1."""

import argparse
from importlib.metadata import version
import json
import math
from pathlib import Path
import re
from urllib.parse import urlsplit

from prometheus_client import parser as prometheus
from prometheus_client.openmetrics import parser as openmetrics


WRITER = "novarocks_backend_connector_write_writer_totals"
OPENS = "novarocks_backend_connector_write_writer_opens_total"
EXPECTED_ROWS = 6 * 2_000
CONTENT_TYPES = {
    "openmetrics": "application/openmetrics-text; version=1.0.0; charset=utf-8",
    "prometheus": "text/plain; version=0.0.4",
    "json": "application/json",
}
# Capture the on-the-wire token, including labels containing quoted braces.
# Both upstream parsers run first. They normalize legacy counter sample names,
# so they cannot by themselves establish the spelling sent on the wire.
RAW_SAMPLE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{((?:[^"\\}]|"(?:[^"\\]|\\.)*")*)\})?[ \t]+([^ \t]+)'
)


def require(condition, description):
    if not condition:
        raise ValueError(description)


def read_response(directory, port, path, content_type, *, metrics):
    record = json.loads((directory / "response-000000.json").read_bytes())
    target = urlsplit(record["uri"])
    actual_path = target.path + ("?" + target.query if target.query else "")
    require(
        (target.scheme, target.hostname, target.port, actual_path)
        == ("http", "127.0.0.1", port, path),
        f"{directory}: response addressed to {record['uri']}, expected local port {port}{path}",
    )
    require(
        record["method"] == "GET" and record["status"] == 200 and not record["interrupted"],
        f"{directory}: capture does not have a complete HTTP 200 GET",
    )
    headers = record["headers"]
    types = [value for name, value in headers if name.lower() == "content-type"]
    require(types == [content_type], f"{directory}: unexpected content type {types!r}")
    if metrics:
        vary = {
            member.strip().lower()
            for name, value in headers
            if name.lower() == "vary"
            for member in value.split(",")
        }
        require("accept" in vary, f"{directory}: response lacks Vary: Accept")
    require(
        record["body"] == "response-000000.body",
        f"{directory}: unexpected original response body filename",
    )
    return (directory / record["body"]).read_bytes()


def raw_samples(text, *, open_format):
    for line in text.split("\n"):
        if not line or line.startswith("#"):
            continue
        match = RAW_SAMPLE.match(line)
        require(match is not None, f"cannot read original sample line {line!r}")
        name, raw_labels, value = match.groups()
        labels = prometheus.parse_labels(raw_labels or "", openmetrics=open_format)
        yield name, labels, float(value)


def one_sample(samples, name, labels):
    matches = [
        value
        for sample_name, sample_labels, value in samples
        if sample_name == name and sample_labels == labels
    ]
    require(
        len(matches) == 1,
        f"expected exactly one {name}{labels!r}, observed {len(matches)}",
    )
    value = matches[0]
    require(math.isfinite(value) and value >= 0, f"{name}{labels!r}: unexpected value {value}")
    return value


def check_histogram(families, json_samples):
    for family in families:
        if family.type != "histogram":
            continue
        for sample in family.samples:
            if sample.name != family.name + "_bucket" or sample.labels.get("le") != "+Inf":
                continue
            if sample.value <= 0:
                continue
            labels = {key: value for key, value in sample.labels.items() if key != "le"}
            samples = [(row.name, row.labels, row.value) for row in family.samples]
            require(
                any(
                    name == sample.name
                    and tags.get("le") != "+Inf"
                    and {key: value for key, value in tags.items() if key != "le"} == labels
                    for name, tags, _ in samples
                ),
                f"{family.name}{labels!r} histogram has no finite bucket",
            )
            count = one_sample(samples, family.name + "_count", labels)
            require(count == sample.value, f"{family.name}{labels!r}: +Inf differs from count")
            one_sample(samples, family.name + "_sum", labels)
            # Runtime histograms may change between scrapes. JSON still exposes
            # the original labels and count/sum as its existing projection.
            one_sample(json_samples, family.name + "_count", labels)
            one_sample(json_samples, family.name + "_sum", labels)
            return
    raise ValueError("no nonempty histogram was captured on the BE")


def check_text(body, *, open_format, json_samples):
    text = body.decode("utf-8")
    if open_format:
        require(
            text.endswith("# EOF\n") and text.split("\n").count("# EOF") == 1,
            "OpenMetrics scrape lacks exactly one terminal EOF line",
        )
        families = list(openmetrics.text_string_to_metric_families(text))
        writer_name, absent_name = WRITER + "_total", WRITER
    else:
        require("# EOF" not in text.split("\n"), "Prometheus 0.0.4 scrape contains EOF")
        families = list(prometheus.text_string_to_metric_families(text))
        writer_name, absent_name = WRITER, WRITER + "_total"

    for family_name in (WRITER, OPENS.removesuffix("_total")):
        require(
            [family.type for family in families if family.name == family_name] == ["counter"],
            f"wrong metadata for counter family {family_name}",
        )
    check_histogram(families, json_samples)
    samples = list(raw_samples(text, open_format=open_format))
    emitted_names = {name for name, _, _ in samples}
    require(
        absent_name not in emitted_names and OPENS + "_total" not in emitted_names,
        f"scrape contains an incorrect alternate counter sample name: {absent_name} or {OPENS}_total",
    )
    one_sample(samples, OPENS, {"outcome": "opened"})
    return {
        unit: one_sample(samples, writer_name, {"unit": unit})
        for unit in ("rows", "commit_fragments")
    }


def read_json_samples(body):
    data = json.loads(body)
    require(isinstance(data, list), "JSON metrics body is not an array")
    samples = []
    for row in data:
        tags = row["tags"]
        require(isinstance(tags, dict) and isinstance(tags.get("metric"), str), "invalid JSON tags")
        samples.append(
            (tags["metric"], {key: value for key, value in tags.items() if key != "metric"}, row["value"])
        )
    return samples


def check_capture(directory, index):
    identity = json.loads((directory / "process.json").read_bytes())
    launch = identity["launch"]
    ready = launch["ready"]
    port = ready["http_port"]
    require(
        identity["index"] == index
        and identity["backend_process_id"]
        and identity["build_identity"]
        and launch["pid"] > 0
        and launch["process_start_token"]
        and port > 0,
        f"{directory}: missing captured BE process identity",
    )
    info = json.loads(
        read_response(directory / "info", port, "/v1/info", "application/json", metrics=False)
    )
    require(
        info["nodeId"] == ready["installation_node_id"]
        and info["environment"] == ready["environment"]
        and info["coordinator"] is False
        and info["starting"] is False
        and info["state"] == "ACTIVE"
        and info["nodeVersion"]["version"],
        f"{directory}: HTTP identity disagrees with the exact launch",
    )

    json_samples = read_json_samples(
        read_response(
            directory / "json", port, "/metrics?type=json", CONTENT_TYPES["json"], metrics=True
        )
    )
    require(
        WRITER + "_total" not in {name for name, _, _ in json_samples},
        "JSON projection rewrote the original writer sample name",
    )
    json_values = {
        unit: one_sample(json_samples, WRITER, {"unit": unit})
        for unit in ("rows", "commit_fragments")
    }
    values = {"json": json_values}
    for name in ("openmetrics", "prometheus"):
        body = read_response(directory / name, port, "/metrics", CONTENT_TYPES[name], metrics=True)
        values[name] = check_text(body, open_format=name == "openmetrics", json_samples=json_samples)
        require(
            values[name] == json_values,
            f"{directory}: {name} writer counters {values[name]} differ from JSON {json_values}",
        )
    return identity, values


def verify(artifact_root):
    root = artifact_root / "connector-distributed-writer-dataflow" / "writer-scrapes"
    totals = {format_name: {"rows": 0, "commit_fragments": 0} for format_name in CONTENT_TYPES}
    seen = set()
    for index in range(3):
        before_identity, before = check_capture(root / "before" / f"be-{index}", index)
        after_identity, after = check_capture(root / "after" / f"be-{index}", index)
        process = before_identity["backend_process_id"]
        require(process not in seen, f"BE[{index}]: duplicate backend process {process}")
        seen.add(process)
        require(before_identity == after_identity, f"BE[{index}]: process changed between scrapes")
        for format_name, counters in totals.items():
            for unit in counters:
                baseline = before[format_name][unit]
                measured = after[format_name][unit]
                require(
                    0 < baseline <= measured,
                    f"BE[{index}]: invalid {format_name} {unit} baseline/delta {baseline} -> {measured}",
                )
                counters[unit] += measured - baseline
    for name, counters in totals.items():
        require(
            counters["rows"] == EXPECTED_ROWS,
            f"{name}: expected {EXPECTED_ROWS} writer rows across the three BEs, got {counters['rows']}",
        )
        require(counters["commit_fragments"] > 0, f"{name}: no commit fragments were produced")
    return totals


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--artifact-root", type=Path, required=True)
    args = cli.parse_args()
    try:
        require(
            version("prometheus-client") == "0.22.1",
            "requires prometheus-client==0.22.1",
        )
        result = verify(args.artifact_root)
    except (OSError, ValueError, KeyError, TypeError) as error:
        cli.exit(1, f"verify_scrapes: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
