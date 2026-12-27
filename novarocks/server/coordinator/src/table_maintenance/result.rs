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
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use novarocks_coordination::delivery::ResultField as QueryResultColumn;
use novarocks_query::api::{
    LocalResultBuffer, LocalResultProducer, LocalUtf8Column, OwnedLocalResult, PreparedLocalArrays,
    PreparedLocalArrow,
};
#[cfg(test)]
use novarocks_query::api::{QueryResult, build_arrow_query_result};
use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_query_results::ResultPayloadBytes;
use std::{alloc::Layout, sync::Arc};

use novarocks_table_maintenance::{MaintenanceActionOutcome, ProcedureMetrics};

/// One writer and one reader, both polled under the original statement.
#[derive(Clone, Default)]
pub(crate) struct StepOutput(Arc<std::sync::Mutex<Option<MaintenanceActionOutcome>>>);

impl StepOutput {
    pub(crate) fn complete(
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

    pub(crate) fn take(&self) -> Result<MaintenanceActionOutcome, QueryServiceError> {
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
pub(crate) fn optimize_result(outcome: MaintenanceActionOutcome) -> Result<QueryResult, String> {
    let values = optimize_values(outcome)?;
    let rows: [_; 3] = std::array::from_fn(|i| (OPTIMIZE_METRIC_NAMES[i], values[i]));
    table_execute_metrics(&rows, "build Iceberg optimize metrics")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MaintenanceReportShape {
    OrphanCleanup,
    Optimize,
    OptimizeManifests,
    ExpireSnapshots,
    AddFiles,
}

impl MaintenanceReportShape {
    const fn names(self) -> &'static [&'static str] {
        match self {
            Self::OrphanCleanup => &ORPHAN_METRIC_NAMES,
            Self::Optimize => &OPTIMIZE_METRIC_NAMES,
            Self::OptimizeManifests => &MANIFEST_METRIC_NAMES,
            Self::ExpireSnapshots => &[],
            Self::AddFiles => &["added_data_files"],
        }
    }
}

/// Storage for the original guarded operation's output before its first
/// effect. Final counts fill the prepared slots and reuse the declaration.
pub(crate) struct PreparedMaintenanceReport {
    names: StringArray,
    // Kept until the first table contributes rows, including an all-zero report.
    empty: Option<(StringArray, Int64Array)>,
    values: LocalResultBuffer<i64>,
    values_owner: PreparedLocalArrow<i64>,
    validity: Option<(LocalResultBuffer<u8>, PreparedLocalArrow<u8>)>,
    local: PreparedLocalArrays,
    shape: MaintenanceReportShape,
    // Held while Product projects source u64 counts through ProcedureMetrics.
    conversion: Option<ResultPayloadBytes>,
}

impl PreparedMaintenanceReport {
    pub(crate) fn prepare(
        producer: LocalResultProducer,
        shape: MaintenanceReportShape,
    ) -> Result<Self, QueryServiceError> {
        let names = shape.names();
        let rows = names.len();
        let nullable = matches!(
            shape,
            MaintenanceReportShape::Optimize | MaintenanceReportShape::AddFiles
        );
        let backing = producer.reserve_result_layout(&[
            ("metric_name", Layout::new::<StringArray>()),
            ("metric_value", Layout::new::<Int64Array>()),
        ])?;
        let optional_rows = matches!(
            shape,
            MaintenanceReportShape::OrphanCleanup | MaintenanceReportShape::OptimizeManifests
        );
        let conversion = if optional_rows {
            let layout = Layout::array::<(&'static str, i64)>(rows)
                .map_err(|_| report_error("maintenance metric conversion layout overflows"))?;
            Some(producer.reserve(layout.size())?)
        } else {
            None
        };
        let mut data = LocalResultBuffer::new();
        data.reserve_exact(&producer, names.iter().map(|name| name.len()).sum())?;
        let mut offsets = LocalResultBuffer::<i32>::new();
        offsets.reserve_exact(&producer, rows + 1)?;
        offsets.extend(&producer, &[0])?;
        for name in names {
            data.extend(&producer, name.as_bytes())?;
            let end = i32::try_from(data.len())
                .map_err(|_| report_error("maintenance metric name offset overflows"))?;
            offsets.extend(&producer, &[end])?;
        }
        let names = StringArray::new(
            OffsetBuffer::new(ScalarBuffer::from(offsets.into_arrow(&producer)?)),
            data.into_arrow(&producer)?,
            None,
        );
        let mut values = LocalResultBuffer::new();
        values.reserve_exact(&producer, rows)?;
        values.extend(&producer, &[0; ORPHAN_METRIC_NAMES.len()][..rows])?;
        let values_owner = values.prepare_arrow(&producer)?;
        let validity = if nullable {
            let mut bitmap = LocalResultBuffer::new();
            bitmap.reserve_exact(&producer, 1)?;
            // Start OPTIMIZE at three known zeros. An unknown count from
            // any participating table clears its bit for the whole statement.
            let initial = if shape == MaintenanceReportShape::Optimize {
                (1_u8 << rows) - 1
            } else {
                0
            };
            bitmap.extend(&producer, &[initial])?;
            let owner = bitmap.prepare_arrow(&producer)?;
            Some((bitmap, owner))
        } else {
            None
        };
        let empty = if optional_rows {
            let names = LocalUtf8Column::new(&producer, 0, false)?.finish(&producer)?;
            let values = Int64Array::new(ScalarBuffer::from(Vec::<i64>::new()), None);
            Some((names, values))
        } else {
            None
        };
        let local = producer.prepare_arrays(
            vec![
                column("metric_name", DataType::Utf8, false),
                column("metric_value", DataType::Int64, nullable),
            ],
            backing,
        )?;
        Ok(Self {
            names,
            empty,
            values,
            values_owner,
            validity,
            local,
            shape,
            conversion,
        })
    }

    /// Accumulate only successful table outcomes in the original result
    /// allocation. The caller discards the report on any statement error.
    pub(crate) fn merge(
        &mut self,
        outcome: MaintenanceActionOutcome,
    ) -> Result<(), QueryServiceError> {
        let names = self.shape.names();
        let totals = self.values.as_mut_slice();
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
                let (bitmap, _) = self.validity.as_mut().expect("prepared nullable metrics");
                for (index, value) in values.into_iter().enumerate() {
                    if let Some(value) = value {
                        add(index, &mut totals[index], value)?;
                    } else {
                        bitmap.as_mut_slice()[0] &= !(1 << index);
                    }
                }
            }
            (
                MaintenanceReportShape::OrphanCleanup
                | MaintenanceReportShape::OptimizeManifests
                | MaintenanceReportShape::ExpireSnapshots,
                MaintenanceActionOutcome::Procedure { metrics: None },
            ) => {}
            (
                MaintenanceReportShape::OrphanCleanup | MaintenanceReportShape::OptimizeManifests,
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
                self.empty = None;
            }
            _ => {
                return Err(report_error(
                    "maintenance outcome differs from its prepared report",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn finish_procedure(
        mut self,
        metrics: Option<ProcedureMetrics>,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.merge(MaintenanceActionOutcome::Procedure { metrics })?;
        self.finish()
    }

    pub(crate) fn finish_optimize(
        mut self,
        outcome: MaintenanceActionOutcome,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        self.merge(outcome)?;
        self.finish()
    }

    pub(crate) fn finish_add_files(
        mut self,
        count: u32,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        if !matches!(self.shape, MaintenanceReportShape::AddFiles) {
            return Err(report_error("ADD FILES report declaration is absent"));
        }
        self.values.as_mut_slice()[0] = i64::from(count);
        let (bitmap, _) = self.validity.as_mut().expect("prepared ADD FILES bitmap");
        bitmap.as_mut_slice()[0] = 1;
        self.finish()
    }

    pub(crate) fn finish(mut self) -> Result<OwnedLocalResult, QueryServiceError> {
        drop(self.conversion.take());
        if let Some((names, values)) = self.empty {
            drop((self.names, self.values, self.values_owner));
            return self.local.finish(vec![Arc::new(names), Arc::new(values)]);
        }
        let producer = self.local.producer();
        let rows = self.values.len();
        let values = self
            .values
            .into_prepared_arrow(producer, self.values_owner)?;
        let validity = match self.validity {
            Some((bitmap, owner)) => Some(NullBuffer::new(BooleanBuffer::new(
                bitmap.into_prepared_arrow(producer, owner)?,
                0,
                rows,
            ))),
            None => None,
        };
        let values = Int64Array::new(ScalarBuffer::from(values), validity);
        self.local
            .finish(vec![Arc::new(self.names), Arc::new(values)])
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
pub(crate) fn add_files_result(file_count: u32) -> Result<QueryResult, String> {
    table_execute_metrics(
        &[("added_data_files", Some(i64::from(file_count)))],
        "build Iceberg ADD FILES metrics",
    )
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
