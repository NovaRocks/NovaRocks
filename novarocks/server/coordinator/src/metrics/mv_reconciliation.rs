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

//! Round observations belong to one coordinator, including the live index sampler.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prometheus::{Gauge, IntCounter, IntCounterVec, IntGauge, Opts, Registry};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Trigger {
    Regular,
    CatchUp,
}

impl Trigger {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::CatchUp => "catch_up",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Outcome {
    Complete,
    Partial,
    Abandoned,
}

impl Outcome {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Abandoned => "abandoned",
        }
    }
}

pub(crate) struct Metrics {
    running: IntGauge,
    catalogs_processed: IntGauge,
    rounds: IntCounterVec,
    last_duration: Gauge,
    last_completed: Gauge,
    index_entries: IntGauge,
    count_entries: Box<dyn Fn() -> usize + Send + Sync>,
    skipped_views: IntCounter,
    catalog_retries: IntCounter,
}

impl Metrics {
    pub(super) fn register(
        registry: &Registry,
        count_entries: impl Fn() -> usize + Send + Sync + 'static,
    ) -> prometheus::Result<Self> {
        let opts =
            |name: &str, help: &str| Opts::new(format!("novarocks_mv_reconciliation_{name}"), help);
        let metrics = Self {
            running: IntGauge::with_opts(opts(
                "running",
                "One while a reconciliation round is active.",
            ))?,
            catalogs_processed: IntGauge::with_opts(opts(
                "catalogs_processed",
                "Selected catalogs processed in the current or last round.",
            ))?,
            rounds: IntCounterVec::new(
                opts(
                    "rounds_total",
                    "Finished reconciliation rounds by trigger and outcome.",
                ),
                &["trigger", "outcome"],
            )?,
            last_duration: Gauge::with_opts(opts(
                "last_duration_seconds",
                "Elapsed time of the most recent round, including abandoned rounds.",
            ))?,
            last_completed: Gauge::with_opts(opts(
                "last_completed_timestamp_seconds",
                "Unix time of the last complete or partial index publication, zero before the first.",
            ))?,
            index_entries: IntGauge::with_opts(opts(
                "index_entries",
                "Current MV rewrite candidates across the live index partitions.",
            ))?,
            count_entries: Box::new(count_entries),
            skipped_views: IntCounter::with_opts(opts(
                "skipped_views_total",
                "Listed views that could not be read or resolved.",
            ))?,
            catalog_retries: IntCounter::with_opts(opts(
                "catalog_retries_total",
                "Catalog scans started by a due retry of the same runtime.",
            ))?,
        };
        for trigger in [Trigger::Regular, Trigger::CatchUp] {
            for outcome in [Outcome::Complete, Outcome::Partial, Outcome::Abandoned] {
                metrics
                    .rounds
                    .get_metric_with_label_values(&[trigger.label(), outcome.label()])?;
            }
        }
        for collector in [
            Box::new(metrics.running.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(metrics.catalogs_processed.clone()),
            Box::new(metrics.rounds.clone()),
            Box::new(metrics.last_duration.clone()),
            Box::new(metrics.last_completed.clone()),
            Box::new(metrics.index_entries.clone()),
            Box::new(metrics.skipped_views.clone()),
            Box::new(metrics.catalog_retries.clone()),
        ] {
            registry.register(collector)?;
        }
        Ok(metrics)
    }

    pub(super) fn sample(&self) {
        self.index_entries.set((self.count_entries)() as i64);
    }

    pub(crate) fn start(&self) {
        self.catalogs_processed.set(0);
        self.running.set(1);
    }

    pub(crate) fn catalog_processed(&self) {
        self.catalogs_processed.inc();
    }

    pub(crate) fn skipped_view(&self) {
        self.skipped_views.inc();
    }

    pub(crate) fn catalog_retry(&self) {
        self.catalog_retries.inc();
    }

    pub(crate) fn finish(&self, trigger: Trigger, outcome: Outcome, duration: Duration) {
        self.last_duration.set(duration.as_secs_f64());
        if outcome != Outcome::Abandoned {
            match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(timestamp) => self.last_completed.set(timestamp.as_secs_f64()),
                Err(error) => {
                    tracing::warn!(%error, "MV reconciliation wall clock precedes Unix epoch")
                }
            }
        }
        self.rounds
            .with_label_values(&[trigger.label(), outcome.label()])
            .inc();
        self.running.set(0);
    }
}
