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

//! Evidence for the serial candidates of one refresh comparison. No lock
//! survives an I/O suspension and no entry outlives the comparison.

use super::*;
use novarocks_connector_types::{
    ConnectorReadSourceSelection, OperationIdentity, StatisticsMetricState,
};

#[derive(Default)]
pub(super) struct Evidence {
    historical: Vec<(Origin, ConnectorPreparedSourceRead)>,
    answers: Vec<(Origin, ConnectorTableMetadata, StatisticsEvidence)>,
}

pub(crate) struct Comparison<'a>(&'a MvRefreshPreparationIo);

impl Drop for Comparison<'_> {
    fn drop(&mut self) {
        let evidence = self
            .0
            .cost_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(evidence);
    }
}

struct Origin {
    pin: ConnectorControlPlanningPin,
    identity: OperationIdentity,
}

impl Origin {
    fn new(pin: &ConnectorControlPlanningPin, context: &ConnectorRequestContext) -> Self {
        Self {
            pin: pin.clone(),
            identity: context.identity().clone(),
        }
    }

    fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(self.pin.binding(), other.pin.binding()) && self.identity == other.identity
    }
}

fn same_history(
    a: &ConnectorReadSourcePreparationRequest,
    b: &ConnectorReadSourcePreparationRequest,
) -> bool {
    matches!(a.selection(), ConnectorReadSourceSelection::Snapshot(_))
        && a.selection() == b.selection()
        && a.uses_current_schema() == b.uses_current_schema()
        && a.exact_partition_slice().is_none()
        && b.exact_partition_slice().is_none()
        && a.object_id() == b.object_id()
        && a.to_revision() == b.to_revision()
        && a.name() == b.name()
        && a.observed_table() == b.observed_table()
        && a.observed_source_facts()
            .same_observation(b.observed_source_facts())
}

fn same_table(a: &ConnectorTableMetadata, b: &ConnectorTableMetadata) -> bool {
    a.source_read_facts()
        .zip(b.source_read_facts())
        .is_some_and(|(x, y)| x.same_observation(y))
        && a.identity == b.identity
        && a.statistics_data_version == b.statistics_data_version
        && a.version == b.version
        && a.table == b.table
        && a.schema() == b.schema()
}

fn covers(evidence: &StatisticsEvidence, metrics: &StatisticsMetricRequest) -> bool {
    metrics
        .metrics()
        .iter()
        .all(|metric| evidence.metrics().contains_key(metric))
}

impl MvRefreshPreparationIo {
    // Design: ADR-0420 (docs/adr/ADR-0420-share-cost-evidence-within-one-refresh-comparison.md)
    pub(crate) fn compare_refresh_costs(&self) -> Comparison<'_> {
        let mut scope = self.cost_evidence.lock().unwrap_or_else(|e| e.into_inner());
        assert!(scope.is_none(), "one refresh cost comparison at a time");
        *scope = Some(Evidence::default());
        Comparison(self)
    }

    /// Only callers with a qualified historical projection may enter here.
    /// Never install a historical receipt in the captured To inventory.
    pub(crate) async fn historical_cost_source(
        &self,
        source: &IcebergMvCorePorts,
        pin: &ConnectorControlPlanningPin,
        request: ConnectorReadSourcePreparationRequest,
        context: ConnectorRequestContext,
    ) -> Result<ConnectorPreparedSourceRead, MvApplicationError> {
        context
            .original_operation_control()
            .check_active()
            .map_err(connector_error)?;
        let origin = Origin::new(pin, &context);
        {
            let scope = self.cost_evidence.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((_, receipt)) = scope.as_ref().and_then(|s| {
                s.historical.iter().find(|(key, value)| {
                    key.matches(&origin) && same_history(value.request(), &request)
                })
            }) {
                return Ok(receipt.clone());
            }
        }
        let receipt = self
            .source_read(source, pin, request.clone(), context)
            .await?;
        if same_history(&request, receipt.request())
            && let Some(scope) = self
                .cost_evidence
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_mut()
        {
            scope.historical.push((origin, receipt.clone()));
        }
        Ok(receipt)
    }

    pub(super) fn cost_answer(
        &self,
        pin: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
        metrics: &StatisticsMetricRequest,
    ) -> Option<StatisticsEvidence> {
        let origin = Origin::new(pin, context);
        let scope = self.cost_evidence.lock().unwrap_or_else(|e| e.into_inner());
        scope.as_ref()?.find(&origin, metadata, metrics)
    }

    pub(super) fn remember_cost_answer(
        &self,
        pin: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
        evidence: &StatisticsEvidence,
    ) {
        if let Some(scope) = self
            .cost_evidence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            scope.remember(Origin::new(pin, context), metadata, evidence);
        }
    }
}

impl Evidence {
    fn find(
        &self,
        origin: &Origin,
        metadata: &ConnectorTableMetadata,
        metrics: &StatisticsMetricRequest,
    ) -> Option<StatisticsEvidence> {
        self.answers
            .iter()
            .rev()
            .find(|(o, table, evidence)| {
                o.matches(origin) && same_table(table, metadata) && covers(evidence, metrics)
            })
            .map(|(_, _, answer)| answer.clone())
    }

    fn remember(
        &mut self,
        origin: Origin,
        metadata: &ConnectorTableMetadata,
        evidence: &StatisticsEvidence,
    ) {
        if evidence
            .metrics()
            .values()
            .any(|state| matches!(state, StatisticsMetricState::Error(_)))
        {
            return;
        }
        // No joining metrics from different responses or retaining a stale revision.
        self.answers.retain(|(o, table, old)| {
            !o.matches(&origin)
                || !same_table(table, metadata)
                || (old.evidence_revision() == evidence.evidence_revision()
                    && !old
                        .metrics()
                        .keys()
                        .all(|metric| evidence.metrics().contains_key(metric)))
        });
        self.answers
            .push((origin, metadata.clone(), evidence.clone()));
    }
}

#[cfg(test)]
mod tests;
