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

#[cfg(test)]
use arrow::array::ArrayRef;
use arrow::array::{Int64Array, StringArray};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::DataType;
use novarocks_coordination::delivery::ResultField as QueryResultColumn;
use novarocks_query::api::{
    LocalResultBuffer, LocalResultProducer, LocalUtf8Column, OwnedLocalResult,
};
#[cfg(test)]
use novarocks_query::api::{QueryResult, build_arrow_query_result};
use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};

use std::{alloc::Layout, sync::Arc};

use crate::{MaintenanceActionOutcome, ProcedureMetrics};

/// One writer and one reader, both polled under the original statement.
#[derive(Clone, Default)]
pub struct StepOutput(Arc<std::sync::Mutex<Option<MaintenanceActionOutcome>>>);

impl StepOutput {
    pub fn complete(
        &self,
        outcome: MaintenanceActionOutcome,
    ) -> Result<novarocks_query::session_control::StatementActionValue, QueryServiceError> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| report_error("maintenance step result lock poisoned"))?;
        if slot.is_some() {
            return Err(report_error("maintenance step completed twice"));
        }
        *slot = Some(outcome);
        Ok(novarocks_query::session_control::StatementActionValue::Ok(
            novarocks_query::session_control::StatementCommandCompletion::empty(),
        ))
    }

    pub fn take(&self) -> Result<MaintenanceActionOutcome, QueryServiceError> {
        self.0
            .lock()
            .map_err(|_| report_error("maintenance step result lock poisoned"))?
            .take()
            .ok_or_else(|| report_error("maintenance step is missing its outcome"))
    }
}

pub(crate) const ORPHAN_METRIC_NAMES: [&str; 5] = [
    "processed_manifests_count",
    "active_files_count",
    "scanned_files_count",
    "deleted_files_count",
    "deleted_bytes",
];

const MANIFEST_METRIC_NAMES: [&str; 4] = [
    "rewritten_manifests_count",
    "added_manifests_count",
    "kept_manifests_count",
    "processed_manifest_entries_count",
];

const OPTIMIZE_METRIC_NAMES: [&str; 3] = [
    "rewritten_data_files_count",
    "removed_delete_files_count",
    "added_data_files_count",
];

fn optimize_values(outcome: MaintenanceActionOutcome) -> Result<[Option<i64>; 3], String> {
    let MaintenanceActionOutcome::RewriteDataFiles {
        rewritten_data_files_count,
        removed_delete_files_count,
        added_data_files_count,
        ..
    } = outcome
    else {
        return Err("OPTIMIZE requires data rewrite outcome facts".into());
    };
    Ok([
        Some(i64::from(rewritten_data_files_count)),
        Some(i64::from(removed_delete_files_count)),
        added_data_files_count.map(i64::from),
    ])
}

#[cfg(test)]
pub fn optimize_result(outcome: MaintenanceActionOutcome) -> Result<QueryResult, String> {
    let values = optimize_values(outcome)?;
    let rows: [_; 3] = std::array::from_fn(|i| (OPTIMIZE_METRIC_NAMES[i], values[i]));
    table_execute_metrics(&rows, "build Iceberg optimize metrics")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaintenanceReportShape {
    RollbackToSnapshot,
    DropExtendedStats,
    OrphanCleanup,
    Optimize,
    OptimizeManifests,
    ExpireSnapshots,
}

impl MaintenanceReportShape {
    const fn names(self) -> &'static [&'static str] {
        match self {
            Self::OrphanCleanup => &ORPHAN_METRIC_NAMES,
            Self::Optimize => &OPTIMIZE_METRIC_NAMES,
            Self::OptimizeManifests => &MANIFEST_METRIC_NAMES,
            Self::ExpireSnapshots | Self::RollbackToSnapshot => &[],
            Self::DropExtendedStats => &["removed_statistics_count"],
        }
    }
}

use novarocks_query::metric_rows::{MetricLayout, PreparedMetricRows};
pub struct PreparedMaintenanceReport {
    shape: MaintenanceReportShape,
    rows: PreparedMetricRows,
}
impl PreparedMaintenanceReport {
    pub fn prepare(
        producer: LocalResultProducer,
        shape: MaintenanceReportShape,
    ) -> Result<Self, QueryServiceError> {
        let layout = match shape {
            MaintenanceReportShape::Optimize => MetricLayout::NullableZeros,
            MaintenanceReportShape::OrphanCleanup | MaintenanceReportShape::OptimizeManifests => {
                MetricLayout::OptionalRows
            }
            MaintenanceReportShape::ExpireSnapshots
            | MaintenanceReportShape::RollbackToSnapshot
            | MaintenanceReportShape::DropExtendedStats => MetricLayout::Required,
        };
        Ok(Self {
            shape,
            rows: PreparedMetricRows::prepare(producer, shape.names(), layout)?,
        })
    }
    /// Accumulate only successful table outcomes in the original result
    /// allocation. The caller discards the report on any statement error.
    pub fn merge(&mut self, outcome: MaintenanceActionOutcome) -> Result<(), QueryServiceError> {
        let names = self.shape.names();
        let (totals, validity) = self.rows.values();
        let add = |index: usize, total: &mut i64, value: i64| -> Result<(), QueryServiceError> {
            *total = total.checked_add(value).ok_or_else(|| {
                report_error(format!(
                    "Table procedure metric {} exceeds bigint",
                    names[index]
                ))
            })?;
            Ok(())
        };
        match (self.shape, outcome) {
            (MaintenanceReportShape::Optimize, outcome) => {
                let values = optimize_values(outcome).map_err(report_error)?;
                let bitmap = validity.expect("prepared nullable metrics");
                for (index, value) in values.into_iter().enumerate() {
                    if let Some(value) = value {
                        add(index, &mut totals[index], value)?;
                    } else {
                        bitmap[0] &= !(1 << index);
                    }
                }
            }
            (
                MaintenanceReportShape::OrphanCleanup
                | MaintenanceReportShape::OptimizeManifests
                | MaintenanceReportShape::ExpireSnapshots
                | MaintenanceReportShape::RollbackToSnapshot,
                MaintenanceActionOutcome::Procedure { metrics: None },
            ) => {}
            (
                MaintenanceReportShape::OrphanCleanup
                | MaintenanceReportShape::OptimizeManifests
                | MaintenanceReportShape::DropExtendedStats,
                MaintenanceActionOutcome::Procedure {
                    metrics: Some(metrics),
                },
            ) => {
                let rows = metrics.into_rows();
                if rows.len() != names.len() {
                    return Err(report_error(
                        "procedure metrics differ from their prepared shape",
                    ));
                }
                for (index, (name, value)) in rows.into_iter().enumerate() {
                    if name != names[index] {
                        return Err(report_error(
                            "procedure metric order differs from its declaration",
                        ));
                    }
                    add(index, &mut totals[index], value)?;
                }
                self.rows.include_rows();
            }
            _ => {
                return Err(report_error(
                    "maintenance outcome differs from its prepared report",
                ));
            }
        }
        Ok(())
    }

    pub fn finish_procedure(
        mut self,
        metrics: Option<ProcedureMetrics>,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.merge(MaintenanceActionOutcome::Procedure { metrics })?;
        self.finish()
    }

    pub fn finish_optimize(
        mut self,
        outcome: MaintenanceActionOutcome,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.merge(outcome)?;
        self.finish()
    }

    pub fn finish(self) -> Result<OwnedLocalResult, QueryServiceError> {
        self.rows.finish()
    }
}
pub(crate) fn local_procedure_result(
    producer: LocalResultProducer,
    metrics: Option<ProcedureMetrics>,
) -> Result<OwnedLocalResult, QueryServiceError> {
    let rows = metrics.map(ProcedureMetrics::into_rows).unwrap_or_default();
    let backing = producer.reserve_result_layout(&[
        ("metric_name", Layout::new::<StringArray>()),
        ("metric_value", Layout::new::<Int64Array>()),
    ])?;
    let mut names = LocalUtf8Column::new(&producer, rows.len(), false)?;
    let mut values = LocalResultBuffer::<i64>::new();
    values.reserve_exact(&producer, rows.len())?;
    for (name, value) in rows {
        names.push(&producer, Some(name))?;
        values.extend(&producer, &[value])?;
    }
    let names = names.finish(&producer)?;
    let values = Int64Array::new(ScalarBuffer::from(values.into_arrow(&producer)?), None);
    producer.finish_arrays(
        vec![
            column("metric_name", DataType::Utf8, false),
            column("metric_value", DataType::Int64, false),
        ],
        vec![Arc::new(names), Arc::new(values)],
        backing,
    )
}

fn report_error(detail: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, detail)
}

#[cfg(test)]
fn table_execute_metrics(
    rows: &[(&str, Option<i64>)],
    context: &str,
) -> Result<QueryResult, String> {
    build_query_result(
        vec![
            column("metric_name", DataType::Utf8, false),
            column("metric_value", DataType::Int64, true),
        ],
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(name, _)| *name),
            )) as ArrayRef,
            Arc::new(Int64Array::from_iter(rows.iter().map(|(_, value)| *value))) as ArrayRef,
        ],
        context,
    )
}

#[cfg(test)]
pub(crate) fn procedure_metrics_result(
    metrics: Option<ProcedureMetrics>,
) -> Result<QueryResult, String> {
    let (names, values): (Vec<_>, Vec<_>) = metrics
        .map(ProcedureMetrics::into_rows)
        .unwrap_or_default()
        .into_iter()
        .unzip();
    build_query_result(
        vec![
            column("metric_name", DataType::Utf8, false),
            column("metric_value", DataType::Int64, false),
        ],
        vec![
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(Int64Array::from(values)) as ArrayRef,
        ],
        "build Iceberg procedure metrics",
    )
}

#[cfg(test)]
fn build_query_result(
    columns: Vec<QueryResultColumn>,
    arrays: Vec<ArrayRef>,
    context: &str,
) -> Result<QueryResult, String> {
    build_arrow_query_result(columns, arrays).map_err(|error| format!("{context} failed: {error}"))
}

fn column(name: &str, data_type: DataType, nullable: bool) -> QueryResultColumn {
    QueryResultColumn::new(
        name,
        novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
    )
}

#[cfg(test)]
mod tests;
