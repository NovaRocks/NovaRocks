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

use std::sync::{Arc, Mutex};

use novarocks_memory::observe::PhysicalMemoryReading;

use super::super::{FileCacheSnapshot, WorkerMetricsRegistry, render_metrics, render_metrics_json};
use super::process_memory;

/// Observe a single registry across scrapes so stale private gauge children
/// cannot hide behind fresh registrations.
#[test]
fn signed_cache_samples_and_excess_follow_the_same_reading_in_both_formats() {
    let current = Arc::new(Mutex::new(FileCacheSnapshot::Disabled));
    let observed = Arc::clone(&current);
    let mut memory = process_memory("system", Vec::new(), PhysicalMemoryReading::default);
    memory.file_cache = Arc::new(move || *observed.lock().unwrap());
    let backend = WorkerMetricsRegistry::new()
        .unwrap()
        .with_process_memory(memory)
        .unwrap();

    for (tagged_bytes, excess) in [(140, 40), (-5, 0), (0, 0), (60, 0), (100, 0)] {
        *current.lock().unwrap() = FileCacheSnapshot::Enabled {
            budget_bytes: 100,
            indexed_bytes: 60,
            tagged_bytes,
        };
        assert_cache_metrics(
            &backend,
            &[
                ("enabled", 1),
                ("budget_bytes", 100),
                ("indexed_bytes", 60),
                ("tagged_bytes", tagged_bytes),
                ("over_budget_bytes", excess),
            ],
        );
    }
    *current.lock().unwrap() = FileCacheSnapshot::Disabled;
    assert_cache_metrics(
        &backend,
        &[("enabled", 0), ("budget_bytes", 0), ("indexed_bytes", 0)],
    );
}

fn assert_cache_metrics(backend: &WorkerMetricsRegistry, expected: &[(&str, i128)]) {
    let prefix = "novarocks_file_cache_";
    let text = render_metrics(backend).unwrap();
    let json: Vec<serde_json::Value> =
        serde_json::from_str(&render_metrics_json(backend).unwrap()).unwrap();
    let rows: Vec<_> = json
        .iter()
        .filter(|row| {
            row["tags"]["metric"]
                .as_str()
                .is_some_and(|name| name.starts_with(prefix))
        })
        .collect();
    assert_eq!(rows.len(), expected.len());
    assert_eq!(
        text.lines().filter(|line| line.starts_with(prefix)).count(),
        expected.len()
    );
    for &(suffix, value) in expected {
        let name = format!("{prefix}{suffix}");
        let line = format!("{name} {value}");
        assert!(text.lines().any(|sample| sample == line), "missing {line}");
        let row = rows
            .iter()
            .find(|row| row["tags"]["metric"] == name)
            .unwrap();
        assert_eq!(row["value"].as_f64(), Some(value as f64), "{name}");
    }
}
