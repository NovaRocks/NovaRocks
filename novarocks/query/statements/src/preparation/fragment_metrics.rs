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

//! Observe shared static plan bytes until their final alias is released.
use prometheus::{Histogram, HistogramOpts, IntCounter, IntGauge, Opts, Registry};
use std::sync::LazyLock as Lazy;

static STATIC_FRAGMENTS_FROZEN: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(Opts::new(
        "novarocks_task_static_fragments_frozen_total",
        "Static fragment plans encoded into frozen bytes.",
    ))
    .expect("register novarocks_task_static_fragments_frozen_total")
});

static STATIC_FRAGMENTS_RETAINED: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_task_static_fragments_retained",
        "Frozen static fragment plans alive in this coordinator.",
    ))
    .expect("register novarocks_task_static_fragments_retained")
});

static STATIC_FRAGMENT_BYTES_RETAINED: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(Opts::new(
        "novarocks_task_static_fragment_bytes_retained",
        "Bytes of frozen static fragment plans alive in this coordinator.",
    ))
    .expect("register novarocks_task_static_fragment_bytes_retained")
});

static STATEMENT_STATIC_FRAGMENT_BYTES: Lazy<Histogram> = Lazy::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "novarocks_task_statement_static_fragment_bytes",
            "Total encoded static fragment bytes in one completed statement freeze.",
        )
        .buckets(prometheus::exponential_buckets(4096.0, 2.0, 20).expect("valid byte buckets")),
    )
    .expect("register novarocks_task_statement_static_fragment_bytes")
});

pub fn register_collectors(registry: &Registry) -> Result<(), String> {
    for collector in [
        Box::new(STATIC_FRAGMENTS_FROZEN.clone()) as Box<dyn prometheus::core::Collector>,
        Box::new(STATIC_FRAGMENTS_RETAINED.clone()),
        Box::new(STATIC_FRAGMENT_BYTES_RETAINED.clone()),
        Box::new(STATEMENT_STATIC_FRAGMENT_BYTES.clone()),
    ] {
        registry
            .register(collector)
            .map_err(|error| format!("register task creation metrics failed: {error}"))?;
    }
    Ok(())
}
pub(super) struct RetainedFragment(i64);
impl Drop for RetainedFragment {
    fn drop(&mut self) {
        STATIC_FRAGMENTS_RETAINED.dec();
        STATIC_FRAGMENT_BYTES_RETAINED.sub(self.0);
    }
}
pub(super) fn static_fragment_frozen(len: usize) -> RetainedFragment {
    let len = i64::try_from(len).unwrap_or(i64::MAX);
    STATIC_FRAGMENTS_FROZEN.inc();
    STATIC_FRAGMENTS_RETAINED.inc();
    STATIC_FRAGMENT_BYTES_RETAINED.add(len);
    RetainedFragment(len)
}
pub fn statement_static_fragments_frozen(lengths: impl Iterator<Item = usize>) {
    STATEMENT_STATIC_FRAGMENT_BYTES.observe(lengths.map(|len| len as f64).sum());
}

#[cfg(any(test, feature = "test-support"))]
pub fn retained_static_fragments() -> (i64, i64) {
    (
        STATIC_FRAGMENTS_RETAINED.get(),
        STATIC_FRAGMENT_BYTES_RETAINED.get(),
    )
}
