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

use std::sync::Arc;

use super::bindings::{BindingScope, CatalogBindings};
use super::unified_statistics::{
    ResolvedStatisticsTable, StatisticsResolutionFailure, UnifiedStatisticsResolver,
};

use crate::preparation::bindings::{QueryTableBinding, QueryTableBindingAdmission};
use novarocks_connector_types::{StatisticsMetric, StatisticsMetricRequest};
use novarocks_sql::compiler::{StatisticsFact, StatisticsNeed};
use novarocks_sql::planning::catalog::materialization_statistics_facts;
use novarocks_sql::planning::dml::{
    DmlStatisticsEvidence, DmlStatisticsFailure, DmlStatisticsSnapshot,
};

/// The actual statistics observer's refusal and its request label travel
/// together. Existing legacy callers render only at their outer String port.
#[derive(Clone, Debug)]
pub struct StatisticsSnapshotFailure {
    pub label: String,
    pub error: novarocks_connector_types::ConnectorError,
}
impl std::fmt::Display for StatisticsSnapshotFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "freeze statistics for {}: {}", self.label, self.error)
    }
}
impl std::error::Error for StatisticsSnapshotFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

#[derive(Clone, Default)]
/// Query-scoped handles for the one unified statistics resolver.  This is not
/// a connector registry: absent pins intentionally produce missing statistics
/// rather than a second latest-resolution path.
pub struct QueryStatisticsContext {
    snapshot: DmlStatisticsSnapshot,
}

impl QueryStatisticsContext {
    pub async fn from_statistics_resolver_with_bindings_async(
        resolver: &UnifiedStatisticsResolver,
        bindings: Arc<BindingScope<impl CatalogBindings, impl Default>>,
        connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Self, String> {
        Self::from_statistics_resolver_with_bindings_async_typed(
            resolver,
            bindings,
            connector_context,
        )
        .await
        .map_err(|error| error.to_string())
    }

    pub async fn from_statistics_resolver_with_bindings_async_typed(
        resolver: &UnifiedStatisticsResolver,
        bindings: Arc<BindingScope<impl CatalogBindings, impl Default>>,
        connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Self, StatisticsSnapshotFailure> {
        let evidence = crate::preparation::request::until_stopped(connector_context, async {
            Ok::<_, novarocks_connector_types::ConnectorError>(
                project_statistics_evidence_async(resolver, &bindings, connector_context).await,
            )
        })
        .await
        .map_err(|error| StatisticsSnapshotFailure {
            label: "statement statistics".into(),
            error,
        })??;
        Ok(Self {
            snapshot: DmlStatisticsSnapshot::from_evidence(evidence),
        })
    }

    pub fn snapshot(&self) -> &DmlStatisticsSnapshot {
        &self.snapshot
    }
}

impl std::ops::Deref for QueryStatisticsContext {
    type Target = DmlStatisticsSnapshot;

    fn deref(&self) -> &Self::Target {
        self.snapshot()
    }
}

/// Resolve a statistics switch only for a connector that declares it. The
/// metadata session is projected for this exact catalog generation and runtime.
pub fn statistics_enabled(
    binding: &novarocks_connector_api::connector::ConnectorControlBinding,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<bool, novarocks_connector_types::ConnectorError> {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as DefaultSource, ConnectorSessionDefaultValue as DefaultValue,
        read_stack::SessionPropertyValue,
    };
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LocalConnectorBindingKey};

    const PROPERTY: &str = "statistics_enabled";
    let Some(default) = binding.session_defaults().get(PROPERTY) else {
        return Ok(true);
    };
    let key = LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    let session = context.metadata_session(&key, binding.control_runtime_id())?;
    match (session.as_ref().and_then(|s| s.property(PROPERTY)), default) {
        (Some(SessionPropertyValue::Boolean(value)), _)
        | (
            None,
            DefaultSource::Public(DefaultValue::Boolean(value))
            | DefaultSource::Private(DefaultValue::Boolean(value)),
        ) => Ok(*value),
        _ => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Admitted statistics_enabled must be a boolean",
        )),
    }
}

/// Observe the same captured binding set and metric request as the original
/// DML snapshot, using only the pinned asynchronous statistics capability.
pub async fn project_statistics_evidence_async(
    resolver: &UnifiedStatisticsResolver,
    bindings: &BindingScope<impl CatalogBindings, impl Default>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<Vec<DmlStatisticsEvidence>, StatisticsSnapshotFailure> {
    let mut evidence = Vec::new();
    for (binding_id, binding) in bindings.captured_bindings() {
        let facts = materialization_statistics_facts(&binding.resolved);
        let metrics = match metric_request(facts.columns()) {
            Ok(metrics) => metrics,
            Err(error) => {
                evidence.push(fatal_statistics_evidence(
                    binding_id,
                    facts.label(),
                    DmlStatisticsFailure::CorruptEvidence(format!("build metric request: {error}")),
                ));
                continue;
            }
        };
        evidence.push(
            project_binding_statistics_for_metrics_async(
                resolver,
                binding_id,
                facts.label(),
                facts.columns(),
                &binding,
                metrics.metrics(),
                &bindings
                    .context_for_binding(binding_id, connector_context)
                    .map_err(|message| StatisticsSnapshotFailure {
                        label: facts.label().to_owned(),
                        error: novarocks_connector_types::ConnectorError::new(
                            novarocks_connector_types::ConnectorErrorKind::Internal,
                            message,
                        ),
                    })?,
            )
            .await?,
        );
    }
    Ok(evidence)
}

pub async fn resolve_statistics_need_async(
    resolver: &UnifiedStatisticsResolver,
    bindings: &BindingScope<impl CatalogBindings, impl Default>,
    need: &StatisticsNeed,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<StatisticsFact, String> {
    let binding_id = need.binding();
    let mut estimate = None;
    let evidence = match bindings.binding(binding_id) {
        Ok(binding) => {
            if need.needs_join_estimate()
                && binding.statistics_pin.is_none()
                && let Some(original) = &binding.source_metadata
            {
                let pin = binding.admission.exact_planning_pin()?;
                estimate = pin
                    .binding()
                    .metadata()
                    .statement_estimate(original, connector_context)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let facts = materialization_statistics_facts(&binding.resolved);
            project_binding_statistics_for_metrics_async(
                resolver,
                binding_id,
                facts.label(),
                facts.columns(),
                &binding,
                need.metrics(),
                &bindings.context_for_binding(binding_id, connector_context)?,
            )
            .await
            .map_err(|error| error.to_string())?
        }
        // An unknown token is a contradiction with the exact catalog fact
        // that introduced this SQL binding. It must not become a best-effort
        // current lookup or a conservative Missing observation.
        Err(_) => {
            let label = format!("SQL binding {binding_id:?}");
            fatal_statistics_evidence(binding_id, &label, DmlStatisticsFailure::BindingMissing)
        }
    };
    StatisticsFact::try_new(need, need.metrics().to_vec(), evidence)
        .map(|fact| fact.with_statement_estimate(estimate))
        .map_err(|error| format!("build statistics completion fact: {error}"))
}

pub async fn project_binding_statistics_for_metrics_async(
    resolver: &UnifiedStatisticsResolver,
    binding_id: novarocks_sql::binding::SqlTableBindingId,
    label: &str,
    columns: &[novarocks_catalog_types::schema::ColumnDef],
    binding: &QueryTableBinding,
    requested_metrics: &[StatisticsMetric],
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<DmlStatisticsEvidence, StatisticsSnapshotFailure> {
    let Some(pin) = binding.statistics_pin.as_ref() else {
        return Ok(DmlStatisticsEvidence::Missing {
            binding: binding_id,
            label: label.to_string(),
            reason: "resolved table does not expose connector statistics".to_string(),
        });
    };
    let planning_pin = match binding.admission.exact_planning_pin() {
        Ok(lease) => lease,
        Err(_) => {
            return Ok(fatal_statistics_evidence(
                binding_id,
                label,
                DmlStatisticsFailure::BindingMissing,
            ));
        }
    };
    let control_binding = planning_pin.binding();
    if control_binding.descriptor().catalog_name != *pin.table.owner() {
        return Ok(fatal_statistics_evidence(
            binding_id,
            label,
            DmlStatisticsFailure::OwnerMismatch,
        ));
    }
    let Some(statistics) = control_binding.statistics() else {
        return Ok(DmlStatisticsEvidence::Missing {
            binding: binding_id,
            label: label.to_string(),
            reason: "resolved connector generation does not expose statistics".to_string(),
        });
    };
    let metrics = match StatisticsMetricRequest::try_new(requested_metrics.to_vec()) {
        Ok(metrics) => metrics,
        Err(error) => {
            return Ok(fatal_statistics_evidence(
                binding_id,
                label,
                DmlStatisticsFailure::CorruptEvidence(format!("build metric request: {error}")),
            ));
        }
    };
    let observed_source = match &binding.admission {
        QueryTableBindingAdmission::MvRewriteSnapshot(..) => {
            // Statistics for an MV output use the same selected storage
            // snapshot as the scan, even if a later catalog head is visible.
            let source = binding
                .source_metadata
                .as_ref()
                .filter(|metadata| {
                    metadata.table == pin.table
                        && metadata.statistics_data_version.as_ref() == Some(&pin.data_version)
                })
                .and_then(|metadata| metadata.source_read_facts());
            let Some(source) = source else {
                return Ok(fatal_statistics_evidence(
                    binding_id,
                    label,
                    DmlStatisticsFailure::CorruptEvidence(
                        "MV statistics lost their original storage observation".to_string(),
                    ),
                ));
            };
            Some(source.clone())
        }
        _ => None,
    };
    let table = ResolvedStatisticsTable {
        table: pin.table.clone(),
        row_mutation_current: match &binding.admission {
            QueryTableBindingAdmission::RowMutationCurrent(_, source) => Some(source.clone()),
            _ => None,
        },
        observed_source,
        data_version: pin.data_version.clone(),
        incarnation: control_binding.incarnation(),
    };
    if !statistics_enabled(control_binding, connector_context).map_err(|error| {
        StatisticsSnapshotFailure {
            label: label.to_owned(),
            error,
        }
    })? {
        if let Err(error) = table.validate_binding(statistics.as_ref()) {
            return Ok(fatal_statistics_evidence(
                binding_id,
                label,
                map_resolution_failure(error),
            ));
        }
        return Ok(DmlStatisticsEvidence::Missing {
            binding: binding_id,
            label: label.to_owned(),
            reason: "Table statistics are disabled for this catalog".to_owned(),
        });
    }
    let evidence = match resolver
        .resolve_async(
            &table,
            statistics.as_ref(),
            metrics,
            connector_context.clone(),
        )
        .await
    {
        Ok(evidence) => evidence,
        // A connector that cannot supply evidence remains the normal
        // conservative path.  Only a fact that contradicts the retained
        // binding is fatal to compilation.
        Err(StatisticsResolutionFailure::Connector(error))
            if matches!(
                error.kind(),
                novarocks_connector_types::ConnectorErrorKind::Cancelled
                    | novarocks_connector_types::ConnectorErrorKind::DeadlineExceeded
            ) =>
        {
            return Err(StatisticsSnapshotFailure {
                label: label.to_owned(),
                error,
            });
        }
        Err(StatisticsResolutionFailure::Connector(error)) => {
            return Ok(DmlStatisticsEvidence::Missing {
                binding: binding_id,
                label: label.to_string(),
                reason: error.to_string(),
            });
        }
        Err(error) => {
            return Ok(fatal_statistics_evidence(
                binding_id,
                label,
                map_resolution_failure(error),
            ));
        }
    };
    Ok(DmlStatisticsEvidence::Available {
        binding: binding_id,
        label: label.to_string(),
        columns: columns.to_vec(),
        evidence: (*evidence).clone(),
    })
}

fn fatal_statistics_evidence(
    binding: novarocks_sql::binding::SqlTableBindingId,
    label: &str,
    failure: DmlStatisticsFailure,
) -> DmlStatisticsEvidence {
    DmlStatisticsEvidence::Fatal {
        binding,
        label: label.to_string(),
        failure,
    }
}

fn map_resolution_failure(error: StatisticsResolutionFailure) -> DmlStatisticsFailure {
    match error {
        StatisticsResolutionFailure::OwnerMismatch => DmlStatisticsFailure::OwnerMismatch,
        StatisticsResolutionFailure::IncarnationMismatch => {
            DmlStatisticsFailure::IncarnationMismatch
        }
        StatisticsResolutionFailure::DataVersionMismatch => {
            DmlStatisticsFailure::DataVersionMismatch
        }
        StatisticsResolutionFailure::CorruptEvidence(message) => {
            DmlStatisticsFailure::CorruptEvidence(message)
        }
        StatisticsResolutionFailure::Connector(error) => DmlStatisticsFailure::CorruptEvidence(
            format!("unexpected connector error after conservative mapping: {error}"),
        ),
    }
}

fn metric_request(
    columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<StatisticsMetricRequest, novarocks_connector_types::ConnectorError> {
    StatisticsMetricRequest::try_new(
        novarocks_sql::planning::statistics_bounds::statistics_metrics(columns).into_vec(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_sql::column_value_type::ColumnValueType;
    fn column(name: &str) -> ColumnDef {
        ColumnDef::from_value_type(
            name.into(),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            None,
        )
        .expect("declared statistics fixture column")
    }

    #[test]
    fn request_uses_stable_column_metric_names() {
        let request = metric_request(&[column("k")]).unwrap();
        assert_eq!(request.metrics().len(), 6);
        assert!(request.metrics().contains(&StatisticsMetric::ThetaNdv {
            column: Arc::from("k"),
        }));
    }
}
