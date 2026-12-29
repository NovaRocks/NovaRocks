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
//! Actual SQL author probe for the NDV HAVING first blocker.
use arrow::datatypes::DataType;
use arrow::datatypes::{Field, Schema};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadRelationPayload, ConnectorReadSelector,
    ConnectorTablePlanningFacts,
};
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadReference, ExactInputVersion,
};
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::ScanFilterDecision;
use novarocks_sql::compiler::{
    CatalogRelationFact, ConnectorReadColumnFact, ConnectorReadFact, ConnectorReadLimitFact,
    ConnectorReadNeed, ConnectorReadPredicateFact, ConnectorReadRequestBinding,
    ConnectorReadStaticContract, ProjectedReadProperties, SqlFactBatch, SqlNeedBatch,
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

pub fn ndv_sql_source_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    ndv_sql_source_with_semantics(
        functions,
        sql,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
}
fn ndv_sql_source_with_semantics(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    compile_columns(
        functions,
        sql,
        sql_semantics,
        fixture_optimizer_settings(),
        &[
            ("k", DataType::Int32),
            ("v", DataType::Int32),
            ("s", DataType::Utf8),
        ],
    )
}

pub fn sql_source_with_columns_in(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    columns: &[(&str, DataType)],
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    sql_source_with_optimizer_settings_in(functions, sql, columns, fixture_optimizer_settings())
}

pub fn fixture_optimizer_settings() -> SessionOptimizerSettings {
    SessionOptimizerSettings {
        disabled_rules: vec!["FoldConstant".into()],
        enable_materialized_view_rewrite: Some(false),
        enable_common_subexpr_reuse: Some(false),
        ..SessionOptimizerSettings::default()
    }
}

pub fn sql_source_with_optimizer_settings_in(
    functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    columns: &[(&str, DataType)],
    optimizer_settings: SessionOptimizerSettings,
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    compile_columns(
        functions,
        sql,
        novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        optimizer_settings,
        columns,
    )
}

fn compile_columns(
    functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    optimizer_settings: SessionOptimizerSettings,
    columns: &[(&str, DataType)],
) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    let control = SqlCompileControl::unbounded();
    let request = SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([91; 16]).unwrap(),
        SqlStatementInput::parsed_query(crate::parse_query(sql)),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics,
            current_catalog: None,
            current_database: "fixture".into(),
            optimizer_settings,
        },
        SqlPlanningEnvironment::Distributed,
        Arc::new(functions.metadata().clone()),
        functions,
        // Explicit fixture admission; neither capacity grant nor defaults.
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 64,
            max_array_nodes: 1024,
            max_logical_elements: 4096,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        }),
        control.clone(),
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
        DEFAULT_COMPLETION_LIMITS,
    );
    let mut progress =
        SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap();
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    loop {
        let compilation = match progress {
            SqlCompileProgress::Complete(completed) => return completed.into_plan(),
            SqlCompileProgress::Incomplete(compilation) => compilation,
        };
        let facts = match compilation.needs() {
            SqlNeedBatch::CatalogRelations(needs) => SqlFactBatch::CatalogRelations(
                needs
                    .iter()
                    .map(|need| {
                        let relation = need.relation();
                        // These are the original CREATE TABLE facts, not inferred
                        // from the query projection or manufactured physical nodes.
                        let schema = Arc::new(Schema::new(
                            columns
                                .iter()
                                .map(|(name, ty)| Field::new(*name, ty.clone(), true))
                                .collect::<Vec<_>>(),
                        ));
                        let resolved = materialize_connector_read_table(ConnectorReadTableFacts {
                            catalog: relation.catalog.clone(),
                            namespace: relation.namespace.clone(),
                            table: relation.table.clone(),
                            columns: columns
                                .iter()
                                .map(|(name, ty)| ColumnDef {
                                    name: (*name).into(),
                                    data_type: ty.clone(),
                                    nullable: true,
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
                        assert_eq!(catalog_table(&resolved).columns.len(), columns.len());
                        for (actual, (name, ty)) in
                            catalog_table(&resolved).columns.iter().zip(columns)
                        {
                            assert_eq!(actual.name, *name);
                            assert_eq!(&actual.data_type, ty);
                            assert!(actual.nullable);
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
                                label: "ndv_original_nullable_fixture".into(),
                                reason: "fixture provides no statistics".into(),
                            },
                        )
                        .unwrap()
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            SqlNeedBatch::ConnectorRelations(needs) => SqlFactBatch::ConnectorRelations(
                needs
                    .iter()
                    .map(novarocks_sql::compiler::ConnectorRelationFact::declined)
                    .collect(),
            ),
            SqlNeedBatch::ConnectorReads(needs) => SqlFactBatch::ConnectorReads(
                needs
                    .iter()
                    .map(|need| {
                        ConnectorReadFact::negotiated(need, connector_contract(need)).unwrap()
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            other => panic!("unexpected original NDV fixture needs: {other:?}"),
        };
        progress = SqlCompiler::finish(compilation, facts, &control).unwrap();
    }
}

fn connector_binding() -> ConnectorReadBinding {
    let connector_name = ConnectorName::parse("iceberg").expect("connector name");
    let catalog_name = CatalogName::parse("lakehouse").expect("catalog name");
    ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    )
}

fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![category as u8 + 1].into(),
    )
}

pub fn connector_contract(need: &ConnectorReadNeed) -> ConnectorReadStaticContract {
    let guarantee = if need.predicates().iter().all(|p| p.exact_eligible()) {
        ScanFilterDecision::Exact
    } else {
        ScanFilterDecision::PruningOnly
    };
    let binding = connector_binding();
    ConnectorReadStaticContract {
        sql_binding: need.binding(),
        request: ConnectorReadRequestBinding::from_need(need),
        read: ConnectorReadReference {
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
            novarocks_sql::compiler::ConnectorReadRelationNeed::Metadata { .. }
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
                ConnectorReadColumnFact::new(
                    column.ordinal(),
                    ConnectorColumnReference {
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
            .map(|predicate| ConnectorReadPredicateFact::new(predicate.occurrence(), guarantee))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        limit: need.limit().map_or(
            ConnectorReadLimitFact::NotRequested,
            ConnectorReadLimitFact::Exact,
        ),
        provided_properties: ProjectedReadProperties::unconstrained(),
        coverage_evidence: Box::default(),
    }
}
