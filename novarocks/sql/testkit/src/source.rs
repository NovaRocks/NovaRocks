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
//! Shared real SQL completion over explicit Connector input facts; no value evaluator.
//! The completed public guarantee follows the existing NULL-policy author;
//! these declarations neither replay runtime data nor claim runtime execution.
use arrow::datatypes::DataType;
use arrow::datatypes::{Field, Schema};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
    ConnectorReadRelationPayload, ConnectorReadSelector, ConnectorTablePlanningFacts,
};
use novarocks_physical_plan::{
    ExactInputVersion, PredicateGuaranteeKind, ProviderColumnReference, ProviderReadReference,
};
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::{
    CatalogRelationFact, ProviderReadColumnFact, ProviderReadFact, ProviderReadLimitFact,
    ProviderReadNeed, ProviderReadPredicateFact, ProviderReadProperties,
    ProviderReadRequestBinding, ProviderReadStaticContract, SqlFactBatch, SqlNeedBatch,
    StatisticsFact,
};
use novarocks_sql::planning::catalog::{
    ConnectorReadTableFacts, catalog_table, materialize_connector_read_table,
};
use novarocks_sql::planning::dml::DmlStatisticsEvidence;
use std::sync::Arc;

use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl, SqlCompileIntent,
    SqlCompileProgress, SqlCompiler, SqlFinalPlanCompileRequest, SqlPlanningEnvironment,
    SqlSessionContext, SqlStatementInput,
};

pub fn sql_source_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    dtype: DataType,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_semantics_in(
        functions,
        sql,
        dtype,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
}
pub fn sql_source_with_semantics_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    dtype: DataType,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_explicit_single_field(
        functions,
        sql,
        Field::new("k", dtype, false),
        sql_semantics,
        None,
    )
}
/// Compile the same fixture with the normal SQL constant-folding rule enabled.
pub fn sql_source_with_folding_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    dtype: DataType,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_folding_and_semantics_in(
        functions,
        sql,
        dtype,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
}

/// Enable constant folding with the exact semantics used by the unfolded oracle.
pub fn sql_source_with_folding_and_semantics_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    dtype: DataType,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    compile_fields(
        functions,
        sql,
        &[Field::new("k", dtype, false)],
        sql_semantics,
        None,
        true,
    )
    .unwrap()
}

/// A fixture source fact is explicit; it is never inferred from test data.
pub fn sql_source_with_single_field_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    field: Field,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_explicit_single_field(
        functions,
        sql,
        field,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        None,
    )
}
/// Same SQL semantics, with a real admitted optimizer setting preserving a
/// Core ScanResidual. This is not the original default plan/site.
pub fn sql_source_with_single_field_and_core_residuals_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    field: Field,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_explicit_single_field(
        functions,
        sql,
        field,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        Some(false),
    )
}
fn sql_source_with_explicit_single_field(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    field: Field,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    static_predicate_offer: Option<bool>,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_explicit_fields(
        functions,
        sql,
        &[field],
        sql_semantics,
        static_predicate_offer,
    )
}
/// Explicit original relation declarations for multi-column SQL fixtures.
/// This shares the one original fact/resume/provider author, never a second plan.
pub fn sql_source_with_declared_fields_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    fields: &[Field],
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_explicit_fields(
        functions,
        sql,
        fields,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        None,
    )
}
fn sql_source_with_explicit_fields(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    fields: &[Field],
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    static_predicate_offer: Option<bool>,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    compile_fields(
        functions,
        sql,
        fields,
        sql_semantics,
        static_predicate_offer,
        false,
    )
    .unwrap()
}

pub fn try_sql_source_with_declared_fields_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    fields: &[Field],
) -> Result<
    novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
    novarocks_sql::compiler::SqlCompileProgressError,
> {
    compile_fields(
        functions,
        sql,
        fields,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        None,
        false,
    )
}

fn compile_fields(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    fields: &[Field],
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    static_predicate_offer: Option<bool>,
    fold_constants: bool,
) -> Result<
    novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
    novarocks_sql::compiler::SqlCompileProgressError,
> {
    let control = SqlCompileControl::unbounded();
    let request = SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([91; 16]).unwrap(),
        SqlStatementInput::parsed_query(crate::parse_query(sql)),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics,
            current_catalog: None,
            current_database: "fixture".into(),
            optimizer_settings: SessionOptimizerSettings {
                disabled_rules: if fold_constants {
                    Vec::new()
                } else {
                    vec!["FoldConstant".into()]
                },
                enable_materialized_view_rewrite: Some(false),
                enable_common_subexpr_reuse: Some(false),
                enable_connector_static_predicate_pushdown: static_predicate_offer,
                ..SessionOptimizerSettings::default()
            },
        },
        SqlPlanningEnvironment::Distributed,
        Arc::new(functions.metadata().clone()),
        functions,
        // Explicit fixture admission; neither capacity grant nor defaults.
        crate::sql_fixture_constant_policy(),
        control.clone(),
        PipelineDopDomain {
            min: 1,
            max: 8,
            requires_power_of_two: true,
        },
        DEFAULT_COMPLETION_LIMITS,
    );
    let mut progress = SqlCompiler::start(request.try_into_completion()?, &control)?;
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    loop {
        let compilation = match progress {
            SqlCompileProgress::Complete(completed) => return Ok(completed.into_plan()),
            SqlCompileProgress::Incomplete(compilation) => compilation,
        };
        let facts = match compilation.needs() {
            SqlNeedBatch::CatalogRelations(needs) => SqlFactBatch::CatalogRelations(
                needs
                    .iter()
                    .map(|need| {
                        let relation = need.relation();
                        let schema = Arc::new(Schema::new(fields.to_vec()));
                        let resolved = materialize_connector_read_table(ConnectorReadTableFacts {
                            catalog: relation.catalog.clone(),
                            namespace: relation.namespace.clone(),
                            table: relation.table.clone(),
                            columns: fields
                                .iter()
                                .map(|field| ColumnDef {
                                    name: field.name().clone(),
                                    data_type: field.data_type().clone(),
                                    nullable: field.is_nullable(),
                                    write_default: None,
                                    logical_type: None,
                                })
                                .collect(),
                            iceberg_row_lineage_metadata_columns: Vec::new(),
                            schema,
                            binding: bindings.allocate().unwrap(),
                            selector: ConnectorReadSelector::Current,
                            planning_facts: ConnectorTablePlanningFacts::empty(),
                        })
                        .unwrap()
                        .into_resolved_table();
                        for (ordinal, field) in fields.iter().enumerate() {
                            assert_eq!(
                                catalog_table(&resolved).columns[ordinal].nullable,
                                field.is_nullable()
                            );
                        }
                        CatalogRelationFact::resolved(need, resolved).unwrap()
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(
                needs
                    .iter()
                    .map(|need| {
                        StatisticsFact::try_new(
                            need,
                            need.metrics().to_vec(),
                            DmlStatisticsEvidence::Missing {
                                binding: need.binding(),
                                label: "original_nonnull_fixture".into(),
                                reason: "fixture provides no statistics".into(),
                            },
                        )
                        .unwrap()
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            SqlNeedBatch::ProviderReads(needs) => SqlFactBatch::ProviderReads(
                needs
                    .iter()
                    .map(|need| {
                        ProviderReadFact::negotiated(need, provider_contract(need)).unwrap()
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            other => panic!("unexpected original nonnull fixture needs: {other:?}"),
        };
        progress = SqlCompiler::finish(compilation, facts, &control)?;
    }
}

fn connector_binding() -> ConnectorReadBinding {
    let provider_id = ConnectorProviderId::parse("iceberg").expect("provider id");
    let instance_id = ConnectorInstanceId::parse("lakehouse").expect("instance id");
    ConnectorReadBinding::new(
        ConnectorInstanceDescriptor {
            provider_id,
            instance_id: instance_id.clone(),
        },
        CatalogHandle::new(instance_id, CatalogVersion::from_bytes([3; 32])),
    )
}

fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().provider_id.clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![category as u8 + 1].into(),
    )
}

fn provider_contract(need: &ProviderReadNeed) -> ProviderReadStaticContract {
    let guarantee = if need.predicates().iter().all(|p| p.exact_eligible()) {
        PredicateGuaranteeKind::Exact
    } else {
        PredicateGuaranteeKind::PruningOnly
    };
    let binding = connector_binding();
    ProviderReadStaticContract {
        sql_binding: need.binding(),
        request: ProviderReadRequestBinding::from_need(need),
        read: ProviderReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new([9]).expect("input version"),
            relation: ConnectorReadRelationPayload::new(
                need.relation().relation_kind(),
                encoded(&binding, ConnectorCodecCategory::ReadTable),
                encoded(&binding, ConnectorCodecCategory::ReadView),
            ),
        },
        metadata_kind: matches!(
            need.relation(),
            novarocks_sql::compiler::ProviderReadRelationNeed::Metadata { .. }
        )
        .then(|| {
            novarocks_connector_types::ConnectorReadMetadataKind::try_new("$fixture-metadata")
                .expect("fixture metadata kind")
        }),
        selection_digest: [8; 32],
        schema: need
            .columns()
            .iter()
            .map(|column| {
                ProviderReadColumnFact::new(
                    column.ordinal(),
                    ProviderColumnReference {
                        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn),
                    },
                    column.engine_type().clone(),
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        predicates: need
            .predicates()
            .iter()
            .map(|predicate| ProviderReadPredicateFact::new(predicate.occurrence(), guarantee))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        limit: need.limit().map_or(
            ProviderReadLimitFact::NotRequested,
            ProviderReadLimitFact::Exact,
        ),
        provided_properties: ProviderReadProperties::unconstrained(),
        coverage_evidence: Box::default(),
    }
}

pub fn sql_source(sql: &str, dtype: DataType) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_in(
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        sql,
        dtype,
    )
}

pub fn sql_source_with_semantics(
    sql: &str,
    dtype: DataType,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_semantics_in(
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        sql,
        dtype,
        sql_semantics,
    )
}

pub fn sql_source_with_declared_fields(
    sql: &str,
    fields: &[Field],
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_declared_fields_in(
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        sql,
        fields,
    )
}
