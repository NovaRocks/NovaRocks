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

//! Exercise private need constructors, continuations, fact validation and
//! retained byte accounting before a compiler step can resume.

mod time_travel_exchange;

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::fixtures::{connector_binding, encoded, read_contract};
use arrow::datatypes::DataType;
use bytes::Bytes;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorName,
};
use novarocks_connector_types::{ConnectorValue, Domain, TupleDomain};
use novarocks_connector_types::{
    StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision, StatisticsMetricState,
    StatisticsMissing, StatisticsMissingKind, StatisticsRowCoverage,
};
use novarocks_physical_plan::{
    Distribution, FragmentBuilder, FragmentId, FragmentSink, NodeKind, OutputPort, PhysicalNode,
    PhysicalProperties, PipelineDopDomain, ResultField, ResultPort, RowMultiplicity, ValueOrigin,
};

use super::*;
use crate::planner::table::{
    ScanSource, SqlMvTargetStatePartitionConstraint, SqlMvTargetStateRowFilter,
    SqlMvTargetStateScan, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef,
};

fn minimal_plan(version: PlanVersionId) -> PlanBuilder {
    let mut fragment = FragmentBuilder::new(FragmentId::new(1));
    let node = fragment.reserve_node_id().unwrap();
    let ty = ValueType::new(DataType::Int64, false);
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let kind = crate::test_constants::insert(&mut constants, crate::test_constants::i64(1)(&ty));
    let expression = fragment
        .unit(node)
        .unwrap()
        .add(None, ty.clone(), kind)
        .unwrap();
    let expression = fragment
        .unit(node)
        .unwrap()
        .root(
            expression,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::AllPorts,
        )
        .unwrap();
    let output = fragment
        .add_value(
            ty.clone(),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    fragment
        .insert_node_unchecked(PhysicalNode {
            id: node,
            expressions: None,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([output]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .unwrap();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .unwrap();
    let unit = fragment
        .take_unit_builder(node)
        .unwrap()
        .seal(vec![], &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    fragment.install_unit(node, Arc::new(unit)).unwrap();
    let fragment = fragment
        .finish_definition(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = PlanBuilder::new(version).with_constant_pools(constants);
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(ResultPort {
        fragment: FragmentId::new(1),
        output: OutputPort {
            node,
            columns: Box::from([output]),
        },
        fields: Box::from([ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::Plain,
            name: "one".into(),
            alias: None,
            value: output,
            ty,
        }]),
    })
    .unwrap();
    plan
}

fn catalog_need(id: u32, target: CatalogLookupTarget) -> CatalogRelationNeed {
    CatalogRelationNeed::try_new(
        CompileNeedId::new(id),
        TableIdentity::new("iceberg", "db", "orders"),
        target,
    )
    .unwrap()
}

fn catalog_request(need: CatalogRelationNeed, limits: CompletionLimits) -> SqlCompileRequest {
    SqlCompileRequest::pending(
        CompilerStep::need(
            SqlNeedBatch::CatalogRelations(Box::from([need])),
            CompilerContinuation::test(NeedKind::CatalogRelation),
        ),
        limits,
    )
}

fn resolved_catalog_table(kind: SqlScanKind) -> ResolvedAnalyzerTable {
    ResolvedAnalyzerTable::from_planner(
        Some("iceberg"),
        "db",
        TableDef {
            name: "orders".to_string(),
            columns: Vec::new(),
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new_for_test(1),
                SqlTableIdentity::try_new(
                    "iceberg".to_string(),
                    "db".to_string(),
                    "orders".to_string(),
                )
                .unwrap(),
                kind,
            )),
        },
    )
}

#[test]
fn iceberg_metadata_derived_view_retention_is_charged_to_its_resolved_fact() {
    let kind = MetadataTableKind::Files;
    let need = catalog_need(1, CatalogLookupTarget::IcebergMetadata { kind });
    let table = resolved_catalog_table(SqlScanKind::Metadata {
        kind,
        version: SqlTableVersionSelector::Current,
    });
    let bare = CatalogRelationFact::resolved(&need, table.clone()).unwrap();
    let raw: Arc<str> =
        r#"SELECT count(*) AS file_count FROM "iceberg"."db"."orders$files""#.into();
    let projected = crate::planning::catalog::bind_derived_metadata_view(
        table,
        SqlTableBindingId::new_for_test(1),
        "orders$partitions",
        raw.clone(),
        Arc::from([crate::catalog::SqlViewColumn {
            name: "file_count".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        }]),
    )
    .unwrap();
    let projected = CatalogRelationFact::resolved(&need, projected).unwrap();
    assert!(
        catalog_fact_bytes(&projected).unwrap()
            >= catalog_fact_bytes(&bare).unwrap() + raw.len() as u64
    );
}

fn incomplete(progress: SqlCompileProgress) -> SqlCompilation {
    match progress {
        SqlCompileProgress::Incomplete(compilation) => compilation,
        SqlCompileProgress::Complete(_) => panic!("expected incomplete compilation"),
    }
}

fn test_query(sql: &str) -> novarocks_sql_parser::ast::Query {
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
    query.clone()
}

fn mv_definition(number: u8, base: &str) -> SqlMvRewriteDefinitionFacts {
    let parts = base.split('.').collect::<Vec<_>>();
    SqlMvRewriteDefinitionFacts::try_new(
        crate::compiler::MvIdentity::new(
            novarocks_connector_types::CatalogName::parse("iceberg").unwrap(),
            [number; 16],
        ),
        [11; 32],
        test_query("select 1"),
        crate::compiler::SqlMvDefinitionResolutionContext::try_new(
            "iceberg".to_string(),
            "db".to_string(),
        )
        .unwrap(),
        "iceberg".to_string(),
        Some(TableIdentity::new("iceberg", "db", &format!("mv_{number}"))),
        vec![
            crate::compiler::SqlMvRewriteSourceOccurrenceFacts::try_new(
                crate::compiler::SqlMvRelationOccurrenceId::new(7),
                TableIdentity::new(parts[0], parts[1], parts[2]),
                parts[2].to_string(),
                None,
                crate::compiler::SqlMvRewriteBaseTableFacts::unavailable(
                    "not published".to_string(),
                ),
            )
            .unwrap(),
        ],
    )
    .expect("valid MV definition fixture")
}

fn connector_need(
    id: u32,
    ty: DataType,
    predicates: &[u32],
    limit: Option<u64>,
) -> ConnectorReadNeed {
    connector_need_named(id, "order_key", ty, predicates, limit)
}

fn predicate_constraint(value: i64) -> Constraint<u32> {
    Constraint::of_summary(
        TupleDomain::with_column_domains(BTreeMap::from([(
            0,
            Domain::single_value(ConnectorValue::BigInt(value)).unwrap(),
        )]))
        .unwrap(),
    )
}

fn connector_need_named(
    id: u32,
    column_name: &str,
    ty: DataType,
    predicates: &[u32],
    limit: Option<u64>,
) -> ConnectorReadNeed {
    let predicate_needs = predicates
        .iter()
        .map(|occurrence| {
            ConnectorReadPredicateNeed::new(
                ConnectorPredicateOccurrenceId::new(*occurrence),
                predicate_constraint(i64::from(*occurrence)),
            )
        })
        .collect::<Vec<_>>();
    let connector_type = connector_type_for_engine(&ty).unwrap();
    ConnectorReadNeed::try_new(
        CompileNeedId::new(id),
        ConnectorReadOccurrenceId::new(id),
        SqlTableBindingId::new_for_test(41),
        ConnectorReadRelationNeed::Data {
            relation: TableIdentity::new("iceberg", "db", "orders"),
            version: ConnectorReadVersionNeed::Current,
        },
        [ConnectorReadColumnNeed::try_new(
            0,
            column_name,
            ValueType::new(ty, false),
            connector_type,
        )
        .unwrap()],
        predicate_needs,
        limit,
    )
    .unwrap()
}

fn connector_contract(
    need: &ConnectorReadNeed,
    payload_sentinel: &[u8],
) -> ConnectorReadStaticContract {
    let binding = connector_binding();
    let payload = |category| encoded(&binding, category, payload_sentinel);
    let column = ConnectorReadColumnFact::new(
        0,
        ConnectorColumnReference {
            column_payload: payload(ConnectorCodecCategory::ReadColumn),
        },
        need.columns()[0].engine_type().clone(),
    );
    read_contract(
        need,
        &binding,
        payload,
        Box::from([column]),
        PredicateGuaranteeKind::Exact,
        Box::default(),
    )
}

fn hash_scheme(seed: u8) -> ConnectorHashPartitionScheme {
    ConnectorHashPartitionScheme {
        space: ConnectorPartitionSpaceToken::from_bytes([seed; 32]),
        count: ConnectorPartitionCountToken::from_bytes([seed.wrapping_add(1); 32]),
        admissible: ConnectorPartitionCountDomain {
            min: 1,
            max: 8,
            requires_power_of_two: true,
        },
        algorithm: PartitionHashAlgorithm::ExchangeV1,
    }
}

#[test]
fn exchange_field_metadata_keeps_text_length_not_spare_capacity() {
    use arrow::datatypes::{DataType, Field};
    let field = |key_capacity, value_capacity| {
        let mut key = String::with_capacity(key_capacity);
        key.push('k');
        let mut value = String::with_capacity(value_capacity);
        value.push('v');
        std::sync::Arc::new(
            Field::new("x", DataType::Int32, false)
                .with_metadata(std::collections::HashMap::from([(key, value)])),
        )
    };
    assert_eq!(
        field_ref_bytes(&field(1, 1)).unwrap(),
        field_ref_bytes(&field(64, 96)).unwrap()
    );
    assert_eq!(
        field_ref_bytes(&std::sync::Arc::new(Field::new(
            "x",
            DataType::Int32,
            false
        )))
        .unwrap(),
        (std::mem::size_of::<Field>() + "x".len()) as u64
    );
}

#[test]
fn exchange_union_counts_padded_pairs_and_field_payloads() {
    use arrow::datatypes::{DataType, Field, FieldRef, UnionFields, UnionMode};
    let empty = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
    assert_eq!(data_type_dynamic_bytes(&empty).unwrap(), 0);
    let fields: UnionFields = [(
        3,
        std::sync::Arc::new(Field::new("x", DataType::Int32, false)),
    )]
    .into_iter()
    .collect();
    assert_eq!(
        data_type_dynamic_bytes(&DataType::Union(fields, UnionMode::Sparse)).unwrap(),
        (std::mem::size_of::<(i8, FieldRef)>() + std::mem::size_of::<Field>() + "x".len()) as u64
    );
}

#[test]
fn no_io_plan_completes_during_start() {
    let version = PlanVersionId::try_new([7; 16]).unwrap();
    let request = SqlCompileRequest::ready(
        version,
        minimal_plan(version),
        SqlDisplayIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        [SqlDisplayAnnotation::try_new("optimizer", "stable").unwrap()],
        DEFAULT_COMPLETION_LIMITS,
    );
    let completed = SqlCompiler::start(request, &crate::compiler::SqlCompileControl::unbounded())
        .unwrap()
        .into_complete()
        .unwrap();
    assert_eq!(completed.plan().version(), version);
    assert_eq!(completed.display_annotations()[0].key(), "optimizer");
    assert!(matches!(
        &completed.plan,
        CompletedPlanSource::StructurallyUntrusted(_)
    ));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| completed.into_plan())).is_err(),
        "a raw structural test builder cannot publish an authored source owner"
    );
}

#[test]
fn incomplete_exposes_needs_but_not_a_plan() {
    let need = catalog_need(
        1,
        CatalogLookupTarget::Table {
            mode: TableLookupMode::ExplainStats,
        },
    );
    let progress = SqlCompiler::start(
        catalog_request(need, DEFAULT_COMPLETION_LIMITS),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let SqlCompileProgress::Incomplete(compilation) = progress else {
        panic!("expected catalog need");
    };
    assert!(matches!(
        compilation.needs(),
        SqlNeedBatch::CatalogRelations(needs) if needs.len() == 1
    ));
    assert!(matches!(
        SqlCompileProgress::Incomplete(compilation).into_complete(),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::PlanIsIncomplete
        ))
    ));
}

#[test]
fn ordinary_and_metadata_catalog_lookups_are_distinct_typed_requests() {
    let table = catalog_need(
        1,
        CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        },
    );
    let metadata = catalog_need(
        2,
        CatalogLookupTarget::IcebergMetadata {
            kind: MetadataTableKind::Entries,
        },
    );
    assert_ne!(table.target(), metadata.target());
    assert!(matches!(
        metadata.target(),
        CatalogLookupTarget::IcebergMetadata {
            kind: MetadataTableKind::Entries
        }
    ));

    let mut fact = CatalogRelationFact::missing(&metadata, "not found").unwrap();
    fact.target = table.target();
    assert!(matches!(
        validate_fact_semantics(
            &SqlNeedBatch::CatalogRelations(Box::from([metadata.clone()])),
            &SqlFactBatch::CatalogRelations(Box::from([fact])),
        ),
        Err(CompletionProtocolError::CatalogLookupTargetMismatch { .. })
    ));

    let ordinary_fact = resolved_catalog_table(SqlScanKind::ConnectorRead);
    assert!(CatalogRelationFact::resolved(&table, ordinary_fact).is_ok());

    let metadata_fact = resolved_catalog_table(SqlScanKind::Metadata {
        kind: MetadataTableKind::Entries,
        version: crate::planner::table::SqlTableVersionSelector::Current,
    });
    assert!(CatalogRelationFact::resolved(&metadata, metadata_fact).is_ok());

    let wrong_metadata_kind = resolved_catalog_table(SqlScanKind::Metadata {
        kind: MetadataTableKind::Files,
        version: crate::planner::table::SqlTableVersionSelector::Current,
    });
    assert!(matches!(
        CatalogRelationFact::resolved(&metadata, wrong_metadata_kind),
        Err(CompletionProtocolError::CatalogLookupTargetMismatch { .. })
    ));

    let metadata_for_table = resolved_catalog_table(SqlScanKind::Metadata {
        kind: MetadataTableKind::Entries,
        version: crate::planner::table::SqlTableVersionSelector::Current,
    });
    assert!(matches!(
        CatalogRelationFact::resolved(&table, metadata_for_table),
        Err(CompletionProtocolError::CatalogLookupTargetMismatch { .. })
    ));

    let ordinary_for_metadata = resolved_catalog_table(SqlScanKind::ConnectorRead);
    assert!(matches!(
        CatalogRelationFact::resolved(&metadata, ordinary_for_metadata),
        Err(CompletionProtocolError::CatalogLookupTargetMismatch { .. })
    ));

    let mut mismatched_source = resolved_catalog_table(SqlScanKind::ConnectorRead);
    let ScanSource::Sql(source) = &mut mismatched_source.planner.source;
    source.table.table = "other_orders".to_string();
    assert!(matches!(
        CatalogRelationFact::resolved(&table, mismatched_source),
        Err(CompletionProtocolError::CatalogLookupTargetMismatch { .. })
    ));
}

#[test]
fn missing_duplicate_and_wrong_kind_facts_are_rejected_before_resume() {
    let need = catalog_need(
        1,
        CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        },
    );
    let compilation = incomplete(
        SqlCompiler::start(
            catalog_request(need.clone(), DEFAULT_COMPLETION_LIMITS),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    assert!(matches!(
        SqlCompiler::finish(
            compilation,
            SqlFactBatch::CatalogRelations(Box::default()),
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::MissingFact(_)
        ))
    ));

    let compilation = incomplete(
        SqlCompiler::start(
            catalog_request(need.clone(), DEFAULT_COMPLETION_LIMITS),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    let fact = || CatalogRelationFact::missing(&need, "missing").unwrap();
    assert!(matches!(
        SqlCompiler::finish(
            compilation,
            SqlFactBatch::CatalogRelations(Box::from([fact(), fact()])),
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::DuplicateFact(_)
        ))
    ));

    let binding = SqlTableBindingId::new_for_test(1);
    let statistics_need =
        StatisticsNeed::try_new(CompileNeedId::new(1), binding, [StatisticsMetric::RowCount])
            .unwrap();
    let statistics_fact = StatisticsFact::try_new(
        &statistics_need,
        statistics_need.metrics().to_vec(),
        DmlStatisticsEvidence::Missing {
            binding,
            label: "orders".into(),
            reason: "not collected".into(),
        },
    )
    .unwrap();
    let compilation = incomplete(
        SqlCompiler::start(
            catalog_request(need, DEFAULT_COMPLETION_LIMITS),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    assert!(matches!(
        SqlCompiler::finish(
            compilation,
            SqlFactBatch::Statistics(Box::from([statistics_fact])),
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::FactBatchKindMismatch { .. }
        ))
    ));
}

#[test]
fn statistics_fact_requires_exact_metric_coverage_independent_of_order() {
    let binding = SqlTableBindingId::new_for_test(7);
    let null_count = StatisticsMetric::NullCount {
        column: Arc::from("order_key"),
    };
    let need = StatisticsNeed::try_new(
        CompileNeedId::new(9),
        binding,
        [StatisticsMetric::RowCount, null_count.clone()],
    )
    .unwrap();
    let missing = || DmlStatisticsEvidence::Missing {
        binding,
        label: "orders".into(),
        reason: "not collected".into(),
    };

    let fact = StatisticsFact::try_new(
        &need,
        [null_count.clone(), StatisticsMetric::RowCount],
        missing(),
    )
    .expect("metric coverage is set-based");
    assert_eq!(
        fact.metrics(),
        &[null_count.clone(), StatisticsMetric::RowCount]
    );

    assert!(matches!(
        StatisticsFact::try_new(&need, [StatisticsMetric::RowCount], missing()),
        Err(CompletionProtocolError::StatisticsMetricMissing { metric, .. })
            if metric == null_count
    ));
    let maximum = StatisticsMetric::Maximum {
        column: Arc::from("order_key"),
    };
    assert!(matches!(
        StatisticsFact::try_new(
            &need,
            [StatisticsMetric::RowCount, null_count.clone(), maximum.clone()],
            missing(),
        ),
        Err(CompletionProtocolError::StatisticsMetricExtra { metric, .. })
            if metric == maximum
    ));
    assert!(matches!(
        StatisticsFact::try_new(
            &need,
            [
                StatisticsMetric::RowCount,
                null_count.clone(),
                StatisticsMetric::RowCount,
            ],
            missing(),
        ),
        Err(CompletionProtocolError::StatisticsMetricDuplicate { metric, .. })
            if metric == StatisticsMetric::RowCount
    ));
    assert!(matches!(
        StatisticsFact::try_new(
            &need,
            [StatisticsMetric::RowCount, null_count],
            DmlStatisticsEvidence::Missing {
                binding: SqlTableBindingId::new_for_test(8),
                label: "orders".into(),
                reason: "not collected".into(),
            },
        ),
        Err(CompletionProtocolError::StatisticsBindingMismatch { .. })
    ));
}

#[test]
fn statistics_fact_rejects_available_evidence_metric_drift() {
    let binding = SqlTableBindingId::new_for_test(7);
    let null_count = StatisticsMetric::NullCount {
        column: Arc::from("order_key"),
    };
    let need = StatisticsNeed::try_new(
        CompileNeedId::new(9),
        binding,
        [StatisticsMetric::RowCount, null_count.clone()],
    )
    .unwrap();
    let evidence = StatisticsEvidence::try_new(
        StatisticsDataVersion::try_new(Bytes::from_static(b"data-v1")).unwrap(),
        StatisticsEvidenceRevision::try_new(Bytes::from_static(b"evidence-v1")).unwrap(),
        StatisticsRowCoverage::AllVisibleRows,
        BTreeMap::from([(
            StatisticsMetric::RowCount,
            StatisticsMetricState::Missing(StatisticsMissing {
                kind: StatisticsMissingKind::NotCollected,
                message: Arc::from("not collected"),
            }),
        )]),
    )
    .unwrap();

    assert!(matches!(
        StatisticsFact::try_new(
            &need,
            [StatisticsMetric::RowCount, null_count.clone()],
            DmlStatisticsEvidence::Available {
                binding,
                label: "orders".into(),
                columns: Vec::new(),
                evidence,
            },
        ),
        Err(CompletionProtocolError::StatisticsMetricMissing { metric, .. })
            if metric == null_count
    ));

    let maximum = StatisticsMetric::Maximum {
        column: Arc::from("order_key"),
    };
    let missing_state = || {
        StatisticsMetricState::Missing(StatisticsMissing {
            kind: StatisticsMissingKind::NotCollected,
            message: Arc::from("not collected"),
        })
    };
    let evidence = StatisticsEvidence::try_new(
        StatisticsDataVersion::try_new(Bytes::from_static(b"data-v1")).unwrap(),
        StatisticsEvidenceRevision::try_new(Bytes::from_static(b"evidence-v2")).unwrap(),
        StatisticsRowCoverage::AllVisibleRows,
        BTreeMap::from([
            (StatisticsMetric::RowCount, missing_state()),
            (null_count.clone(), missing_state()),
            (maximum.clone(), missing_state()),
        ]),
    )
    .unwrap();
    assert!(matches!(
        StatisticsFact::try_new(
            &need,
            [StatisticsMetric::RowCount, null_count],
            DmlStatisticsEvidence::Available {
                binding,
                label: "orders".into(),
                columns: Vec::new(),
                evidence,
            },
        ),
        Err(CompletionProtocolError::StatisticsMetricExtra { metric, .. })
            if metric == maximum
    ));
}

#[test]
fn nested_fact_bytes_are_rejected_before_the_resume_state_can_retain_them() {
    let need = catalog_need(
        1,
        CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        },
    );
    let limits = CompletionLimits::try_new(1, 1, 256).unwrap();
    let compilation = incomplete(
        SqlCompiler::start(
            catalog_request(need.clone(), limits),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    let fact = CatalogRelationFact::missing(&need, "x".repeat(1024)).unwrap();
    assert!(matches!(
        SqlCompiler::finish(
            compilation,
            SqlFactBatch::CatalogRelations(Box::from([fact])),
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::BudgetExceeded {
                resource: CompletionResource::ExchangeBytes,
                ..
            }
        ))
    ));
}

#[test]
fn oversized_catalog_target_state_is_rejected_before_resume() {
    let need = catalog_need(
        1,
        CatalogLookupTarget::Table {
            mode: TableLookupMode::SchemaOnly,
        },
    );
    let limits = CompletionLimits::try_new(1, 1, 64 * 1024).unwrap();
    let compilation = incomplete(
        SqlCompiler::start(
            catalog_request(need.clone(), limits),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    let planner = TableDef {
        name: "orders".to_string(),
        columns: Vec::new(),
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            SqlTableBindingId::new_for_test(1),
            SqlTableIdentity::try_new(
                "iceberg".to_string(),
                "db".to_string(),
                "orders".to_string(),
            )
            .unwrap(),
            SqlScanKind::MvTargetState {
                facts: SqlMvTargetStateScan {
                    target_table_uuid: "x".repeat(1024 * 1024),
                    target_snapshot_id: Some(7),
                    aggregate_state_layout_version: 1,
                    columns: Vec::new(),
                    group_key_names: Vec::new(),
                    aggregate_state_names: Vec::new(),
                    physical_column_names: Vec::new(),
                    row_id_column_name: "_row_id".to_string(),
                    row_filter: SqlMvTargetStateRowFilter::DeltaInputRowIds {
                        row_id_column_name: "_row_id".to_string(),
                        branch_scope: None,
                    },
                    partition_constraint: SqlMvTargetStatePartitionConstraint::Unpartitioned,
                },
            },
        )),
    };
    let resolved = ResolvedAnalyzerTable::from_planner(Some("iceberg"), "db", planner);
    let fact = CatalogRelationFact::resolved(&need, resolved).unwrap();

    assert!(matches!(
        SqlCompiler::finish(
            compilation,
            SqlFactBatch::CatalogRelations(Box::from([fact])),
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::BudgetExceeded {
                resource: CompletionResource::ExchangeBytes,
                ..
            }
        ))
    ));
}

#[test]
fn structural_accounting_detects_overflow() {
    assert!(matches!(
        checked_add(u64::MAX, 1),
        Err(CompletionProtocolError::ResourceCountOverflow(
            CompletionResource::ExchangeBytes
        ))
    ));
}

#[test]
fn metadata_kind_is_an_exact_connector_fact_and_only_metadata_reads_carry_it() {
    use novarocks_connector_types::ConnectorReadMetadataKind;
    let data = connector_need(1, DataType::Int64, &[], None);
    let mut wrong_data = connector_contract(&data, b"private");
    wrong_data.metadata_kind = Some(ConnectorReadMetadataKind::try_new("$snapshots").unwrap());
    assert!(matches!(
        ConnectorReadFact::negotiated(&data, wrong_data),
        Err(CompletionProtocolError::ConnectorRelationKindMismatch { .. })
    ));
    let mut metadata = data.clone();
    metadata.relation = ConnectorReadRelationNeed::Metadata {
        relation: TableIdentity::new("iceberg", "db", "orders"),
        kind: MetadataTableKind::Snapshots,
        version: ConnectorReadVersionNeed::Current,
    };
    let mut exact = connector_contract(&metadata, b"private");
    exact.metadata_kind = Some(ConnectorReadMetadataKind::try_new("$snapshots").unwrap());
    let fact = ConnectorReadFact::negotiated(&metadata, exact.clone()).unwrap();
    assert_eq!(
        fact.contract().metadata_kind.as_ref().unwrap().as_str(),
        "$snapshots"
    );
    let full_bytes = connector_fact_bytes(&fact).unwrap();
    exact.metadata_kind = None;
    assert!(matches!(
        ConnectorReadFact::negotiated(&metadata, exact),
        Err(CompletionProtocolError::ConnectorRelationKindMismatch { .. })
    ));
    let mut longer = fact.clone();
    longer.contract.metadata_kind =
        Some(ConnectorReadMetadataKind::try_new("$snapshots-extra").unwrap());
    assert_eq!(connector_fact_bytes(&longer).unwrap() - full_bytes, 6);
}

#[test]
fn stale_connector_contract_rejects_changed_request_semantics() {
    let original_need = connector_need(1, DataType::Int64, &[7], Some(10));
    let stale = connector_contract(&original_need, b"provider-private");
    let mut changed_predicate = connector_need(4, DataType::Int64, &[7], Some(10));
    changed_predicate.predicates[0].constraint = predicate_constraint(99);
    changed_predicate.filter = predicate_constraint(99);
    let mut changed_version = connector_need(6, DataType::Int64, &[7], Some(10));
    changed_version.relation = ConnectorReadRelationNeed::Data {
        relation: TableIdentity::new("iceberg", "db", "orders"),
        version: ConnectorReadVersionNeed::Snapshot(23),
    };
    let mut changed_window = connector_need(7, DataType::Int64, &[7], Some(10));
    changed_window.relation = ConnectorReadRelationNeed::Delta {
        relation: TableIdentity::new("iceberg", "db", "orders"),
        from_snapshot_id: 11,
        to_snapshot_id: 19,
    };
    for changed_need in [
        connector_need(2, DataType::Int32, &[7], Some(10)),
        connector_need_named(3, "customer_key", DataType::Int64, &[7], Some(10)),
        changed_predicate,
        connector_need(5, DataType::Int64, &[7], Some(11)),
        changed_version,
        changed_window,
    ] {
        assert!(matches!(
            ConnectorReadFact::negotiated(&changed_need, stale.clone()),
            Err(CompletionProtocolError::ConnectorRequestMismatch { id })
            if id == changed_need.id()
        ));
    }

    let mut delta = connector_need(8, DataType::Int64, &[7], Some(10));
    delta.relation = ConnectorReadRelationNeed::Delta {
        relation: TableIdentity::new("iceberg", "db", "orders"),
        from_snapshot_id: 11,
        to_snapshot_id: 19,
    };
    let delta_contract = connector_contract(&delta, b"provider-private");
    let mut changed_endpoint = delta.clone();
    changed_endpoint.relation = ConnectorReadRelationNeed::Delta {
        relation: TableIdentity::new("iceberg", "db", "orders"),
        from_snapshot_id: 11,
        to_snapshot_id: 20,
    };
    assert!(matches!(
        ConnectorReadFact::negotiated(&changed_endpoint, delta_contract),
        Err(CompletionProtocolError::ConnectorRequestMismatch { id })
            if id == changed_endpoint.id()
    ));
}

#[test]
fn connector_fact_occurrence_must_match_the_exact_need() {
    let need = connector_need(1, DataType::Int64, &[], None);
    let mut fact =
        ConnectorReadFact::negotiated(&need, connector_contract(&need, b"provider-private"))
            .unwrap();
    fact.occurrence = ConnectorReadOccurrenceId::new(99);

    assert!(matches!(
        validate_fact_semantics(
            &SqlNeedBatch::ConnectorReads(Box::from([need])),
            &SqlFactBatch::ConnectorReads(Box::from([fact])),
        ),
        Err(CompletionProtocolError::ConnectorOccurrenceMismatch {
            expected,
            actual,
            ..
        }) if expected == ConnectorReadOccurrenceId::new(1)
            && actual == ConnectorReadOccurrenceId::new(99)
    ));
}

#[test]
fn connector_need_builds_one_exact_combined_filter_from_occurrences() {
    let need = connector_need(1, DataType::Int64, &[7, 9], None);
    assert!(need.filter().summary().is_none());
    assert_eq!(need.predicates().len(), 2);
    assert_eq!(
        connector_expression_node_count(need.filter().expression()),
        1
    );

    let out_of_projection = ConnectorReadNeed::try_new(
        CompileNeedId::new(2),
        ConnectorReadOccurrenceId::new(2),
        SqlTableBindingId::new_for_test(41),
        ConnectorReadRelationNeed::Data {
            relation: TableIdentity::new("iceberg", "db", "orders"),
            version: ConnectorReadVersionNeed::Current,
        },
        [ConnectorReadColumnNeed::try_new(
            0,
            "order_key",
            ValueType::new(DataType::Int64, false),
            ConnectorValueType::BigInt,
        )
        .unwrap()],
        [ConnectorReadPredicateNeed::new(
            ConnectorPredicateOccurrenceId::new(1),
            Constraint::of_summary(
                TupleDomain::with_column_domains(BTreeMap::from([(
                    1,
                    Domain::single_value(ConnectorValue::BigInt(7)).unwrap(),
                )]))
                .unwrap(),
            ),
        )],
        None,
    );
    assert!(matches!(
        out_of_projection,
        Err(CompletionProtocolError::InvalidNeed {
            reason: "connector filter references a column outside the projection",
            ..
        })
    ));
}

#[test]
fn connector_relation_and_type_requests_fail_closed() {
    let identity = TableIdentity::new("iceberg", "db", "orders");
    assert!(matches!(
        connector_relation_need_from_sql_scan(
            CompileNeedId::new(1),
            identity.clone(),
            &SqlScanKind::Metadata {
                kind: MetadataTableKind::Entries,
                version: SqlTableVersionSelector::Snapshot(17),
            },
        )
        .unwrap(),
        ConnectorReadRelationNeed::Metadata {
            kind: MetadataTableKind::Entries,
            version: ConnectorReadVersionNeed::Snapshot(17),
            ..
        }
    ));
    assert!(matches!(
        connector_relation_need_from_sql_scan(
            CompileNeedId::new(1),
            identity.clone(),
            &SqlScanKind::Delta {
                from_snapshot_id: 3,
                to_snapshot_id: 5,
            },
        )
        .unwrap(),
        ConnectorReadRelationNeed::Delta {
            from_snapshot_id: 3,
            to_snapshot_id: 5,
            ..
        }
    ));
    let missing_reference = connector_relation_need_from_sql_scan(
        CompileNeedId::new(1),
        identity,
        &SqlScanKind::ConnectorRead,
    );
    assert!(matches!(
        missing_reference,
        Err(CompletionProtocolError::InvalidNeed {
            reason: "SQL scan kind has no exact connector completion operation",
            ..
        })
    ));
    assert!(matches!(
        ConnectorReadColumnNeed::try_new(
            0,
            "order_key",
            ValueType::new(DataType::Int64, false),
            ConnectorValueType::Integer,
        ),
        Err(CompletionProtocolError::ConnectorReadColumnTypeMismatch { ordinal: 0 })
    ));
}

#[test]
fn connector_accounting_charges_predicate_argument_capacity() {
    fn need_with_argument_capacity(capacity: usize) -> ConnectorReadNeed {
        let mut arguments = Vec::with_capacity(capacity);
        arguments.push(ConnectorExpression::constant_true());
        let expression = ConnectorExpression::Call {
            function: ConnectorFunctionName::try_new("identity").unwrap(),
            value_type: ConnectorValueType::Boolean,
            arguments,
        };
        let predicate = ConnectorReadPredicateNeed::new(
            ConnectorPredicateOccurrenceId::new(1),
            Constraint::try_new(TupleDomain::all(), expression, BTreeMap::new()).unwrap(),
        );
        ConnectorReadNeed::try_new(
            CompileNeedId::new(1),
            ConnectorReadOccurrenceId::new(1),
            SqlTableBindingId::new_for_test(41),
            ConnectorReadRelationNeed::Data {
                relation: TableIdentity::new("iceberg", "db", "orders"),
                version: ConnectorReadVersionNeed::Current,
            },
            [ConnectorReadColumnNeed::try_new(
                0,
                "order_key",
                ValueType::new(DataType::Int64, false),
                ConnectorValueType::BigInt,
            )
            .unwrap()],
            [predicate],
            None,
        )
        .unwrap()
    }

    let compact = need_with_argument_capacity(1);
    let reserved = need_with_argument_capacity(256);
    let difference =
        connector_need_bytes(&reserved).unwrap() - connector_need_bytes(&compact).unwrap();
    assert_eq!(
        difference,
        ((256 - 1) * std::mem::size_of::<ConnectorExpression>()) as u64
    );
}

#[test]
fn connector_accounting_charges_relation_string_capacity() {
    let compact = connector_need(1, DataType::Int64, &[], None);
    let mut reserved = connector_need(1, DataType::Int64, &[], None);
    let mut table = String::with_capacity(512);
    table.push_str("orders");
    let extra_capacity = table.capacity() - table.len();
    reserved.relation = ConnectorReadRelationNeed::Data {
        relation: TableIdentity {
            catalog: "iceberg".to_string(),
            namespace: "db".to_string(),
            table,
        },
        version: ConnectorReadVersionNeed::Current,
    };

    assert_eq!(
        connector_need_bytes(&reserved).unwrap() - connector_need_bytes(&compact).unwrap(),
        extra_capacity as u64
    );
}

#[test]
fn materialized_view_observation_rejects_unrequested_base_and_duplicate_id() {
    let need = MaterializedViewNeed::try_new(
        CompileNeedId::new(1),
        [TableIdentity::new("iceberg", "db", "orders")],
    )
    .unwrap();
    let needs = SqlNeedBatch::MaterializedViews(Box::from([need.clone()]));

    let unrequested = SqlFactBatch::MaterializedViews(Box::from([MaterializedViewFact::observed(
        &need,
        [mv_definition(7, "iceberg.db.customers")],
    )]));
    assert!(matches!(
        validate_fact_semantics(&needs, &unrequested),
        Err(CompletionProtocolError::MaterializedViewBaseMismatch { .. })
    ));

    let definition = mv_definition(9, "iceberg.db.orders");
    let duplicate = SqlFactBatch::MaterializedViews(Box::from([MaterializedViewFact::observed(
        &need,
        [definition.clone(), definition],
    )]));
    assert!(matches!(
        validate_fact_semantics(&needs, &duplicate),
        Err(CompletionProtocolError::DuplicateMaterializedViewDefinition { identity, .. }) if identity.view_uuid == [9;16]
    ));
}

#[test]
fn connector_fact_debug_does_not_expose_opaque_payload() {
    const SENTINEL: &[u8] = b"opaque-provider-payload-sentinel";
    let need = connector_need(1, DataType::Int64, &[], None);
    let fact = ConnectorReadFact::negotiated(&need, connector_contract(&need, SENTINEL)).unwrap();

    let debug = format!("{fact:?}");
    assert!(!debug.contains(std::str::from_utf8(SENTINEL).unwrap()));
    assert!(debug.contains("complete_frozen_contract"));

    let contract_debug = format!("{:?}", fact.contract());
    assert!(!contract_debug.contains(std::str::from_utf8(SENTINEL).unwrap()));
    assert!(!contract_debug.contains("connector_payload_bytes"));

    let sentinel = std::str::from_utf8(SENTINEL).unwrap();
    let column_need = connector_need_named(2, sentinel, DataType::Int64, &[], None);
    assert!(!format!("{column_need:?}").contains(sentinel));
    let relation_need = ConnectorReadRelationNeed::Data {
        relation: TableIdentity::new("iceberg", "db", sentinel),
        version: ConnectorReadVersionNeed::Current,
    };
    assert!(!format!("{relation_need:?}").contains(sentinel));
}

#[test]
fn connector_contract_rejects_payload_from_another_binding() {
    let need = connector_need(1, DataType::Int64, &[], None);
    let mut contract = connector_contract(&need, b"private");
    let other_connector = ConnectorName::parse("paimon").unwrap();
    let other_instance = CatalogName::parse("warehouse").unwrap();
    let other_binding = ConnectorReadBinding::new(
        CatalogHandle::new(other_instance, CatalogVersion::from_bytes([4; 32])),
        other_connector,
    );
    contract.schema[0].column.column_payload = encoded(
        &other_binding,
        ConnectorCodecCategory::ReadColumn,
        b"other-private",
    );
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, contract),
        Err(CompletionProtocolError::ConnectorEnvelopeMismatch { id })
            if id == need.id()
    ));
}

#[test]
fn connector_contract_classifies_every_predicate_occurrence_once() {
    let need = connector_need(1, DataType::Int64, &[5, 7], None);
    let mut missing = connector_contract(&need, b"private");
    missing.predicates = Box::from([ConnectorReadPredicateFact::new(
        ConnectorPredicateOccurrenceId::new(5),
        PredicateGuaranteeKind::Exact,
    )]);
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, missing),
        Err(CompletionProtocolError::ConnectorPredicateMismatch { .. })
    ));

    let mut duplicate = connector_contract(&need, b"private");
    duplicate.predicates = Box::from([
        ConnectorReadPredicateFact::new(
            ConnectorPredicateOccurrenceId::new(5),
            PredicateGuaranteeKind::Exact,
        ),
        ConnectorReadPredicateFact::new(
            ConnectorPredicateOccurrenceId::new(5),
            PredicateGuaranteeKind::PruningOnly,
        ),
    ]);
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, duplicate),
        Err(CompletionProtocolError::ConnectorPredicateMismatch { .. })
    ));
}

#[test]
fn connector_properties_reject_out_of_range_and_duplicate_ordinals() {
    let need = connector_need(1, DataType::Int64, &[], None);
    let mut out_of_range = connector_contract(&need, b"private");
    out_of_range.provided_properties = ProjectedReadProperties {
        distribution: ProjectedReadDistribution::Hash {
            keys: Box::from([1]),
            scheme: hash_scheme(41),
        },
        ordering: Box::default(),
    };
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, out_of_range),
        Err(
            CompletionProtocolError::ConnectorPropertyOrdinalOutOfRange {
                ordinal: 1,
                projection_len: 1,
                ..
            }
        )
    ));

    let mut duplicate_distribution = connector_contract(&need, b"private");
    duplicate_distribution.provided_properties = ProjectedReadProperties {
        distribution: ProjectedReadDistribution::Hash {
            keys: Box::from([0, 0]),
            scheme: hash_scheme(42),
        },
        ordering: Box::default(),
    };
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, duplicate_distribution),
        Err(CompletionProtocolError::ConnectorPropertyDuplicateOrdinal {
            property: "hash distribution",
            ordinal: 0,
            ..
        })
    ));

    let mut duplicate_ordering = connector_contract(&need, b"private");
    duplicate_ordering.provided_properties = ProjectedReadProperties {
        distribution: ProjectedReadDistribution::Unconstrained,
        ordering: Box::from([
            ProjectedReadOrderingKey {
                request_ordinal: 0,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::First,
            },
            ProjectedReadOrderingKey {
                request_ordinal: 0,
                direction: SortDirection::Descending,
                null_ordering: NullOrdering::Last,
            },
        ]),
    };
    assert!(matches!(
        ConnectorReadFact::negotiated(&need, duplicate_ordering),
        Err(CompletionProtocolError::ConnectorPropertyDuplicateOrdinal {
            property: "ordering",
            ordinal: 0,
            ..
        })
    ));
}
