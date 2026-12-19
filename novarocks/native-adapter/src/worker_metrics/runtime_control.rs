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

//! Project original control-runtime observations; never drive protocol work.

use novarocks_worker::{WorkerRuntimeInventory, WorkerTaskControl};

use novarocks_node_management::node_metrics::ControlRuntimeMetrics;
use prometheus::{IntGaugeVec, Opts, Registry};

pub(super) struct RuntimeControlMetrics {
    common: ControlRuntimeMetrics,
    inventory: IntGaugeVec,
    work_labels: IntGaugeVec,
    errors: IntGaugeVec,
}
fn gauge(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec, String> {
    let value = IntGaugeVec::new(Opts::new(name, help), labels)
        .map_err(|error| format!("construct control-runtime observation: {error}"))?;
    registry
        .register(Box::new(value.clone()))
        .map_err(|error| format!("register control-runtime observation: {error}"))?;
    Ok(value)
}
impl RuntimeControlMetrics {
    pub(super) fn new(registry: &Registry) -> Result<Self, String> {
        Ok(Self {
            common: ControlRuntimeMetrics::register(registry)?,
            inventory: gauge(
                registry,
                "novarocks_control_runtime_inventory",
                "Freshly completed bounded traversal over canonical ledger records, covering an observation interval rather than a coherent instant. Work phases are lease phases, not physical executor queues. Missing/incomplete intervals are omitted; no cached or default zero inventory is exported.",
                &["resource"],
            )?,
            work_labels: gauge(
                registry,
                "novarocks_control_runtime_work_labels",
                "Original Work headers by fixed label over a freshly completed inventory interval. Live and unresolved counts are diagnostic, never exit receipts or capacity.",
                &["label", "state"],
            )?,
            errors: gauge(
                registry,
                "novarocks_control_runtime_observation_errors",
                "Typed diagnostic errors in this scrape. A failed optional inventory observation omits its interval without suppressing other original metric owners.",
                &["source", "reason"],
            )?,
        })
    }
    pub(super) fn sample(&self, owner: Option<&WorkerTaskControl>) {
        self.inventory.reset();
        self.work_labels.reset();
        self.errors.reset();
        self.common
            .publish_counters(owner.and_then(WorkerTaskControl::runtime_observation_snapshot));
        // One scrape visits at most this many original records, irrespective
        // of live/retained Context population. Busy never blocks on the ledger.
        let page = match owner
            .map(|owner| owner.try_runtime_inventory_page(256))
            .transpose()
        {
            Ok(page) => page.flatten(),
            Err(error) => {
                use novarocks_worker::WorkerRuntimeObservationError as Error;
                let reason = match error {
                    Error::OwnerIndexNotConfigured(_) => "owner_index_missing",
                    Error::LimitNotConfigured(_) => "limit_not_configured",
                    Error::UnknownDimension(_) => "unknown_dimension",
                    Error::Poisoned => "poisoned",
                    Error::InventoryOverflow => "inventory_overflow",
                };
                self.errors.with_label_values(&["inventory", reason]).set(1);
                None
            }
        };
        let progress = page.as_ref().and_then(|page| {
            Some((
                i64::try_from(page.visited).ok()?,
                i64::try_from(page.cumulative_visited).ok()?,
            ))
        });
        self.common
            .publish_availability("inventory_page", progress.is_some());
        if let Some((visited, cumulative)) = progress {
            self.common
                .publish_ledger("inventory_page_records_visited", visited);
            self.common
                .publish_ledger("inventory_interval_records_visited", cumulative);
        }
        let completed = page.and_then(|page| page.completed);
        if let Some(sample) = completed.as_ref() {
            for label in novarocks_worker::WORK_DIAGNOSTIC_LABELS {
                for (state, counts) in [
                    ("live", &sample.live_by_label),
                    ("unresolved", &sample.unresolved_by_label),
                ] {
                    if let Ok(count) = i64::try_from(counts.get(label).copied().unwrap_or(0)) {
                        self.work_labels
                            .with_label_values(&[label, state])
                            .set(count);
                    }
                }
            }
        }
        let inventory = completed.and_then(inventory_values);
        self.common
            .publish_availability("inventory_interval", inventory.is_some());
        if let Some(inventory) = inventory {
            for (resource, value) in inventory {
                self.inventory.with_label_values(&[resource]).set(value);
            }
        }
    }
}

type ScalarValues = Vec<(&'static str, i64)>;
fn inventory_values(sample: WorkerRuntimeInventory) -> Option<ScalarValues> {
    let mut values = [
        ("records_visited", sample.records_visited),
        ("scopes", sample.scopes),
        ("failed_scopes", sample.failed_scopes),
        ("stopped_scopes", sample.stopped_scopes),
        ("work_admitted", sample.admitted_work),
        ("work_queued", sample.queued_work),
        ("work_started", sample.started_work),
        ("work_body_exited", sample.body_exited_work),
        (
            "work_body_captures_exited_without_children",
            sample.fully_exited_work,
        ),
        ("bound_storage_positions", sample.bound_storage_positions),
        ("reports", sample.reports),
        ("filled_reports", sample.filled_reports),
        (
            "producer_exited_reports_awaiting_retirement",
            sample.producer_exited_reports_awaiting_retirement,
        ),
        (
            "exited_unconsumed_reports",
            sample.exited_unconsumed_reports,
        ),
        ("reservations", sample.reservations),
        ("unresolved_work", sample.unresolved_work),
        ("unused_inputs", sample.unused_owned_slots.inputs),
        ("unused_batches", sample.unused_owned_slots.batches),
        ("unused_effects", sample.unused_owned_slots.effects),
        ("unused_cuts", sample.unused_owned_slots.cuts),
        ("unused_replies", sample.unused_owned_slots.replies),
        ("unused_completions", sample.unused_owned_slots.completions),
        ("unused_captures", sample.unused_owned_slots.captures),
        (
            "unused_work_headers",
            sample.unused_owned_slots.work_headers,
        ),
    ]
    .into_iter()
    .map(|(key, value)| Some((key, i64::try_from(value).ok()?)))
    .collect::<Option<Vec<_>>>()?;
    if let Some(at) = sample.began_at {
        values.push(("interval_began_at_ns", i64::try_from(at.0).ok()?));
    }
    if let Some(at) = sample.ended_at {
        values.push(("interval_ended_at_ns", i64::try_from(at.0).ok()?));
    }
    Some(values)
}
