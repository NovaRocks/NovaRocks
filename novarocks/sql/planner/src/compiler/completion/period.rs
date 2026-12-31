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

//! The SQL occurrence identifies an unevaluated time pointer. The application
//! evaluates it once on its planning CPU before asking the catalog for a snapshot.
//! Rebinding uses the occurrence and the returned fact, never the wall clock.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_functions::{ConstantValidation, ConstantValue, PureEngineFunctionCatalog};
use novarocks_scalar_types::{
    CompilePhase, StatementTimeEnvironment, TemporalMicros, TemporalType, TemporalValue,
};
use novarocks_sql_parser::{
    Span,
    ast::{Expr, LiteralKind, QueryPeriod, QueryPeriodRangeType},
};

use super::CatalogRelationNeed;
use crate::analyze_error::AnalyzeError;
use crate::analyzer::iceberg_ref::{SqlTimeTravelSelection, query_period_end, version_selection};
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::compiler::{
    PreparedRequiredConstant, RequiredConstantInput, RequiredConstantRequest,
    RequiredConstantTarget, SqlCompileControl, SqlCompileError, SqlFunctionCatalog,
    SqlPlannerTableSnapshot, SqlPreparedParameters, prepare_required_constant,
};
use crate::sql_mode::SqlSemanticSettings;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::compiler) enum PeriodKey {
    Version(SqlTimeTravelSelection),
    Time(Arc<QueryPeriod>),
}

impl Hash for PeriodKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Version(key) => key.hash(state),
            Self::Time(period) => period.span.hash(state),
        }
    }
}

fn wrong_type(span: Span) -> AnalyzeError {
    AnalyzeError::type_mismatch(
        "Temporal pointers must be of type timestamp, timestamp with time zone, or date",
        span,
    )
}

impl PeriodKey {
    pub(in crate::compiler) fn from_period(version: &QueryPeriod) -> Result<Self, AnalyzeError> {
        match version.range_type {
            QueryPeriodRangeType::Version => Ok(Self::Version(version_selection(version)?)),
            QueryPeriodRangeType::Timestamp => {
                if let Expr::Literal(literal) = query_period_end(version)? {
                    match &literal.kind {
                        LiteralKind::Long { .. } | LiteralKind::String(_) => {
                            return Err(wrong_type(version.span));
                        }
                        LiteralKind::Null => {
                            return Err(AnalyzeError::invalid_argument(
                                "Pointer value cannot be NULL",
                                version.span,
                            ));
                        }
                        _ => {}
                    }
                }
                Ok(Self::Time(Arc::new(version.clone())))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::compiler) struct CatalogTableSelection {
    pub(super) version: QueryPeriod,
    pub(in crate::compiler) request: PeriodKey,
    pub(super) key: Option<SqlTimeTravelSelection>,
    database: Box<str>,
    semantics: Option<SqlSemanticSettings>,
    parameters: Option<Arc<SqlPreparedParameters>>,
}

impl CatalogTableSelection {
    pub(in crate::compiler) fn try_new(
        version: QueryPeriod,
        database: &str,
    ) -> Result<Self, AnalyzeError> {
        let request = PeriodKey::from_period(&version)?;
        let key = match &request {
            PeriodKey::Version(key) => Some(key.clone()),
            PeriodKey::Time(_) => None,
        };
        Ok(Self {
            version,
            request,
            key,
            database: database.into(),
            semantics: None,
            parameters: None,
        })
    }
}

struct ConstantScope;
impl PlannerTableProvider for ConstantScope {
    fn resolve_table_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        Err("Table references are not allowed in temporal pointers".into())
    }
}

impl CatalogRelationNeed {
    pub(in crate::compiler) fn bind_period_context(
        &mut self,
        semantics: &SqlSemanticSettings,
        parameters: Option<&Arc<SqlPreparedParameters>>,
    ) {
        if let Some(selection) = &mut self.selection
            && selection.key.is_none()
        {
            selection.semantics = Some(semantics.clone());
            selection.parameters = parameters.cloned();
        }
    }

    pub fn needs_timestamp(&self) -> bool {
        self.selection
            .as_ref()
            .is_some_and(|selection| selection.key.is_none())
    }

    pub fn prepare_timestamp(
        &self,
        sealed: Arc<PureEngineFunctionCatalog>,
        policy: ConstantValidation,
        control: &SqlCompileControl,
    ) -> Result<PreparedRequiredConstant, SqlCompileError> {
        let selection = self
            .selection
            .as_ref()
            .filter(|s| s.key.is_none())
            .ok_or_else(|| SqlCompileError::InvalidRequest("No pending temporal pointer".into()))?;
        let expression = query_period_end(&selection.version)?;
        let semantics = selection.semantics.as_ref().ok_or_else(|| {
            SqlCompileError::InvalidRequest("Temporal pointer needs its original session".into())
        })?;
        let prepared = prepare_required_constant(RequiredConstantRequest {
            input: match selection.parameters.as_deref() {
                Some(parameters) => RequiredConstantInput::PreparedExpression {
                    expression,
                    parameters,
                },
                None => RequiredConstantInput::Expression(expression),
            },
            target: RequiredConstantTarget::PreparedTableSelection,
            catalog: &SqlPlannerTableSnapshot::new(&ConstantScope),
            current_database: &selection.database,
            functions: sealed
                .metadata()
                .snapshot_with_execution(Arc::clone(&sealed)),
            sealed_functions: sealed,
            sql_semantics: semantics,
            constant_policy: policy,
            control,
        })?;
        // Reject a non-temporal expression by its SQL type, before a result
        // carrier is constructed for a value that cannot select a snapshot.
        let ty = prepared.value_type();
        if !matches!(
            ty.value_type().temporal(),
            Some(TemporalType::Timestamp(_) | TemporalType::TimestampWithTimeZone(_))
        ) && !matches!(ty.data_type(), DataType::Date32 | DataType::Null)
        {
            return Err(wrong_type(selection.version.span).into());
        }
        Ok(prepared)
    }

    pub fn with_timestamp(
        mut self,
        value: &ConstantValue,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        control.check()?;
        let selection = self
            .selection
            .as_mut()
            .filter(|s| s.key.is_none())
            .ok_or_else(|| SqlCompileError::InvalidRequest("No pending temporal pointer".into()))?;
        let span = selection.version.span;
        let null = || AnalyzeError::invalid_argument("Pointer value cannot be NULL", span);
        let ty = value.value_type();
        let pointer = match ty.value_type().temporal() {
            Some(TemporalType::Timestamp(_) | TemporalType::TimestampWithTimeZone(_)) => value
                .temporal_observed(CompilePhase::Validate, control)?
                .ok_or_else(null)?,
            None if ty.data_type() == &DataType::Date32 => {
                let days = value.try_date32()?.ok_or_else(null)?;
                let micros = i64::from(days).checked_mul(86_400_000_000).ok_or_else(|| {
                    AnalyzeError::numeric_out_of_range("Date outside timestamp range", span)
                })?;
                TemporalValue::Timestamp(TemporalMicros::whole_micros(micros))
            }
            None if ty.data_type() == &DataType::Null => return Err(null().into()),
            _ => return Err(wrong_type(span).into()),
        };
        let time = selection
            .semantics
            .as_ref()
            .and_then(SqlSemanticSettings::statement_time)
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "Temporal pointer needs statement start and time zone".into(),
                )
            })?;
        selection.key = Some(SqlTimeTravelSelection::TimestampMillis(timestamp_millis(
            pointer,
            time,
            ty.data_type() == &DataType::Date32,
            span,
        )?));
        selection.parameters = None;
        Ok(self)
    }
}

fn timestamp_millis(
    pointer: TemporalValue,
    time: StatementTimeEnvironment,
    date: bool,
    span: Span,
) -> Result<i64, AnalyzeError> {
    use novarocks_functions::temporal_zone_rules::{JdkGapPolicy, jdk_local_to_utc};
    let instant = match pointer {
        TemporalValue::Timestamp(local) => jdk_local_to_utc(
            time.zone,
            local,
            if date {
                JdkGapPolicy::StartOfDay
            } else {
                JdkGapPolicy::Advance
            },
        )
        .map_err(|err| AnalyzeError::invalid_argument(err.to_string(), span))?,
        TemporalValue::TimestampWithTimeZone { instant, .. } => instant,
        _ => return Err(wrong_type(span)),
    };
    let start = i128::from(time.start.seconds()) * 1_000_000_000 + i128::from(time.start.nanos());
    let rounded = (instant.as_picos() + 999).div_euclid(1000);
    if rounded >= start {
        return Err(AnalyzeError::invalid_argument(
            "Pointer value is not in the past",
            span,
        ));
    }
    Ok(instant.floor_millis())
}

#[cfg(test)]
mod tests;
