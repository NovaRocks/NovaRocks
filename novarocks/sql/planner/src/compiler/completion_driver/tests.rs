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

//! Verify the SQL completion protocol with private compiler inputs.
//! Check the private physical inputs and original snapshot identities.

mod catalogue_retention;
mod owned_plan_movement;
mod package_semantics;
mod statistics_demand;
mod system_keys;
mod view_completion;

fn collect_connector_test_needs(
    plan: PhysicalPlanNode,
    next_need_ordinal: u32,
    offer_predicates: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(PhysicalPlanNode, Box<[ConnectorReadNeed]>), SqlCompileError> {
    collect_connector_needs(
        plan,
        next_need_ordinal,
        &crate::optimizer::options::SessionOptimizerSettings {
            enable_connector_static_predicate_pushdown: Some(offer_predicates),
            ..Default::default()
        },
        &crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(sql_catalog![Identity]),
            control,
        },
    )
}

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::compiler::ScanFilterDecision;
use arrow::datatypes::DataType;
use novarocks_connector_types::StatisticsMetric;
use novarocks_physical_plan::NodeKind;
use novarocks_physical_plan::ValueType;

use super::*;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact, ConnectorReadPredicateFact,
    DEFAULT_COMPLETION_LIMITS, MaterializedViewFact, SqlCancellationObservation, SqlCompilation,
    SqlCompileProgress, SqlCompileProgressError, SqlFactBatch, StatisticsFact,
};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use crate::planning::dml::DmlStatisticsEvidence;

use crate::testkit::completion::request;

fn request_with_mv(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    mv_enabled: bool,
) -> SqlFinalPlanCompileRequest {
    crate::testkit::completion::driver_request(
        authors,
        sql,
        intent,
        mv_enabled,
        SqlCompileControl::unbounded(),
        DEFAULT_COMPLETION_LIMITS,
    )
}

fn connector_type_scan(value_type: ValueType, count: usize) -> PhysicalPlanNode {
    use crate::analysis::OutputColumn;
    use crate::binding::SqlTableBindingScopeId;
    use crate::column_id::ColumnId;
    use crate::planner::payload::PlanScanNode;
    use crate::planner::physical::{PhysicalPlanKind, PhysicalPlanStats, PlannerConfidence};
    use std::num::{NonZeroU32, NonZeroU64};
    let columns = (0..count)
        .map(|index| OutputColumn {
            column_id: ColumnId(index as u32 + 1),
            name: format!("c{index}"),
            value_type: value_type.clone(),
            is_internal: false,
        })
        .collect::<Vec<_>>();
    let scan = PlanScanNode {
        database: "db".into(),
        table: TableDef {
            name: "t".into(),
            columns: columns
                .iter()
                .map(|column| {
                    novarocks_catalog_types::schema::ColumnDef::from_value_type(
                        column.name.clone(),
                        column.value_type.clone(),
                        None,
                    )
                    .unwrap()
                })
                .collect(),
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new(
                    SqlTableBindingScopeId::new(NonZeroU64::new(1).unwrap()),
                    NonZeroU32::new(1).unwrap(),
                ),
                SqlTableIdentity {
                    catalog: "iceberg".into(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        },
        alias: None,
        columns: columns.clone(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    };
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Scan(scan.into()),
        children: vec![],
        output_columns: columns,
        stats: PhysicalPlanStats {
            row_layout: Vec::new(),
            output_row_count: 0.0,
            output_size_bytes: Some(0.0),
            rows_known: true,
            row_count_confidence: PlannerConfidence::Fallback,
            column_statistics: Default::default(),
            cost_estimate: None,
            reorder_cost: None,
            estimate_facts: Default::default(),
        },
        probe_runtime_filters: vec![],
    }
}

#[test]
fn connector_completion_keeps_source_uuid_and_rejects_same_carrier_root_forgery() {
    use novarocks_scalar_types::ValueLogicalType;
    for logical in [ValueLogicalType::Uuid, ValueLogicalType::Physical] {
        let value_type =
            ValueType::try_with_logical_type(DataType::FixedSizeBinary(16), true, logical).unwrap();
        let plan = connector_type_scan(value_type.clone(), 1);
        let (_, needs) =
            collect_connector_test_needs(plan.clone(), 7, false, &SqlCompileControl::unbounded())
                .unwrap();
        assert_eq!(needs[0].columns()[0].engine_type(), &value_type);
        let mut forged = plan;
        forged.output_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                forged.output_columns[0].value_type.data_type().clone(),
                forged.output_columns[0].value_type.nullable(),
                if logical == ValueLogicalType::Uuid {
                    ValueLogicalType::Physical
                } else {
                    ValueLogicalType::Uuid
                },
            )
            .unwrap();
        assert!(matches!(
            collect_connector_test_needs(forged, 7, false, &SqlCompileControl::unbounded()),
            Err(SqlCompileError::Compilation(_))
        ));
    }
}

#[test]
fn connector_completion_controls_actual_work_and_never_returns_partial_needs() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct Owner {
        observations: std::sync::Mutex<Vec<u32>>,
        failure: Option<CompileControlError>,
        fail_at: usize,
    }
    impl PureCompileControl for Owner {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::ConnectorValidation);
            let mut observations = self.observations.lock().unwrap();
            observations.push(units);
            if observations.len() == self.fail_at
                && let Some(error) = self.failure.clone()
            {
                return Err(error);
            }
            Ok(())
        }
    }
    let plan = connector_type_scan(ValueType::new(DataType::Int32, false), 320);
    let owner = Owner {
        observations: Default::default(),
        failure: None,
        fail_at: usize::MAX,
    };
    let (_, needs) = collect_connector_test_needs(plan.clone(), 0, false, &owner).unwrap();
    assert_eq!(needs[0].columns().len(), 320);
    let observations = owner.observations.lock().unwrap().clone();
    assert_eq!(observations[0], 0);
    assert!(observations.iter().all(|units| *units <= 256));
    assert!(observations.iter().sum::<u32>() >= 320 * 3);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        // Entry, real interior work and final publication all preserve the
        // exact typed error even if the owner would allow another call.
        for fail_at in [1, 2, observations.len()] {
            let owner = Owner {
                observations: Default::default(),
                failure: Some(error.clone()),
                fail_at,
            };
            let result = collect_connector_test_needs(plan.clone(), 0, false, &owner);
            assert!(
                matches!(result, Err(actual) if actual == SqlCompileError::from(error.clone()))
            );
            assert_eq!(owner.observations.lock().unwrap().len(), fail_at);
        }
    }
}

#[test]
fn connector_completion_controls_interior_of_one_nested_column_comparison() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    struct Owner {
        failure: CompileControlError,
        fail_at: usize,
        observations: std::sync::Mutex<Vec<u32>>,
    }
    impl PureCompileControl for Owner {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::ConnectorValidation);
            let mut observations = self.observations.lock().unwrap();
            observations.push(units);
            if observations.len() == self.fail_at {
                Err(self.failure.clone())
            } else {
                Ok(())
            }
        }
    }
    let value_type = ValueType::new(
        DataType::Struct(
            (0..100)
                .map(|index| {
                    arrow::datatypes::Field::new(format!("child{index}"), DataType::Int32, false)
                })
                .collect(),
        ),
        false,
    );
    let mut plan = connector_type_scan(value_type, 1);
    let crate::planner::physical::PhysicalPlanKind::Scan(scan) = &mut plan.kind else {
        panic!("scan fixture");
    };
    // The actual physical source has no declaration to project. Count its
    // traversal separately so the failure below must occur in comparison.
    scan.table.columns[0].logical_type = None;
    let mut source_work = 0;
    let source_value_type = scan.table.columns[0]
        .declared_value_type_observed::<crate::column_value_type::ColumnValueTypeError>(|| {
            source_work += 1;
            Ok(())
        })
        .unwrap();
    let counter = Owner {
        failure: CompileControlError::Cancelled,
        fail_at: usize::MAX,
        observations: Default::default(),
    };
    let mut preflight_work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &counter,
        CompilePhase::ConnectorValidation,
    )
    .unwrap();
    for value_type in [
        &source_value_type,
        &scan.columns[0].value_type,
        &plan.output_columns[0].value_type,
    ] {
        super::preflight_connector_value_type(value_type, &mut preflight_work).unwrap();
    }
    preflight_work.finish().unwrap();
    let preflight_units = counter.observations.lock().unwrap().iter().sum::<u32>() as usize;
    // Four outer steps precede the source projection and frozen preflight.
    // Their first following full checkpoint must be inside exact Eq.
    let fail_at = (source_work + preflight_units + 4) / 256 + 2;
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let owner = Owner {
            failure: failure.clone(),
            fail_at,
            observations: Default::default(),
        };
        assert!(
            matches!(collect_connector_test_needs(plan.clone(), 0, false, &owner),
            Err(actual) if actual == SqlCompileError::from(failure))
        );
        let observations = owner.observations.lock().unwrap();
        assert_eq!(observations.len(), fail_at);
        assert_eq!(observations[0], 0);
        assert!(observations[1..].iter().all(|units| *units == 256));
    }
    let (_, needs) =
        collect_connector_test_needs(plan, 0, false, &SqlCompileControl::unbounded()).unwrap();
    assert_eq!(needs.len(), 1);
    assert_eq!(needs[0].columns().len(), 1);
}

#[test]
fn connector_completion_uses_complete_types_without_source_attribute_identity() {
    let near = ValueType::new(
        DataType::Struct(
            vec![arrow::datatypes::Field::new(
                "nested",
                DataType::Int32,
                false,
            )]
            .into(),
        ),
        false,
    );
    for length in [1, (16 * 1024) + 1] {
        let source = arrow::datatypes::Field::new("nested", DataType::Int32, false).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "provider.attribute".into(),
                "v".repeat(length),
            )]),
        );
        let same = ValueType::new(DataType::Struct(vec![source.clone()].into()), false);
        assert_eq!(same, near);
        assert_eq!(source.metadata()["provider.attribute"].len(), length);
        let (_, needs) = collect_connector_test_needs(
            connector_type_scan(same, 1),
            0,
            false,
            &SqlCompileControl::unbounded(),
        )
        .unwrap();
        assert_eq!(needs[0].columns()[0].engine_type(), &near);
    }
    let changed = ValueType::new(
        DataType::Struct(
            vec![arrow::datatypes::Field::new(
                "different",
                DataType::Int32,
                false,
            )]
            .into(),
        ),
        false,
    );
    for position in 0..3 {
        let mut plan = connector_type_scan(near.clone(), 1);
        let crate::planner::physical::PhysicalPlanKind::Scan(scan) = &mut plan.kind else {
            panic!("scan fixture")
        };
        match position {
            0 => scan.table.columns[0].data_type = changed.data_type().clone(),
            1 => scan.columns[0].value_type = changed.clone(),
            2 => plan.output_columns[0].value_type = changed.clone(),
            _ => unreachable!(),
        }
        assert!(matches!(
            collect_connector_test_needs(plan, 0, false, &SqlCompileControl::unbounded()),
            Err(SqlCompileError::Compilation(_))
        ));
    }
}

struct CancelOnSecondObservation(AtomicUsize);

impl SqlCancellationObservation for CancelOnSecondObservation {
    fn is_cancelled(&self) -> bool {
        self.0.fetch_add(1, Ordering::AcqRel) >= 1
    }
}

struct DelayOnSecondObservation(AtomicUsize);

impl SqlCancellationObservation for DelayOnSecondObservation {
    fn is_cancelled(&self) -> bool {
        if self.0.fetch_add(1, Ordering::AcqRel) == 1 {
            std::thread::sleep(Duration::from_millis(75));
        }
        false
    }
}

pub(super) fn incomplete(progress: SqlCompileProgress) -> SqlCompilation {
    match progress {
        SqlCompileProgress::Incomplete(compilation) => compilation,
        SqlCompileProgress::Complete(_) => panic!("expected an observation need"),
    }
}

pub(super) fn resolved_table(need: &CatalogRelationNeed) -> ResolvedAnalyzerTable {
    resolved_with_columns(
        need,
        vec![novarocks_catalog_types::schema::ColumnDef {
            name: "order_key".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        }],
    )
}

fn resolved_with_columns(
    need: &CatalogRelationNeed,
    columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
) -> ResolvedAnalyzerTable {
    let relation = need.relation();
    ResolvedAnalyzerTable::from_planner(
        Some(&relation.catalog),
        &relation.namespace,
        TableDef {
            name: relation.table.clone(),
            columns,
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new_for_test(41),
                SqlTableIdentity::try_new(
                    relation.catalog.clone(),
                    relation.namespace.clone(),
                    relation.table.clone(),
                )
                .expect("table identity"),
                match need.target() {
                    crate::compiler::CatalogLookupTarget::SystemTable => {
                        panic!("ordinary table fixture cannot provide a system declaration")
                    }
                    crate::compiler::CatalogLookupTarget::Table { .. } => SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    },
                    crate::compiler::CatalogLookupTarget::IcebergMetadata { kind } => {
                        SqlScanKind::Metadata {
                            kind,
                            version: SqlTableVersionSelector::Current,
                        }
                    }
                },
            )),
        },
    )
}

pub(super) fn connector_contract(need: &ConnectorReadNeed) -> ConnectorReadStaticContract {
    let coverage: Box<[u8]> = if matches!(
        need.relation(),
        crate::compiler::ConnectorReadRelationNeed::Metadata { .. }
    ) {
        Box::from(*b"fixture-metadata-coverage")
    } else {
        Box::default()
    };
    crate::fixtures::projected_read_contract(need, ScanFilterDecision::Exact, coverage)
}

fn catalog_facts(compilation: &SqlCompilation) -> SqlFactBatch {
    catalog_facts_with(compilation, resolved_table)
}

fn catalog_facts_with(
    compilation: &SqlCompilation,
    resolve: fn(&CatalogRelationNeed) -> ResolvedAnalyzerTable,
) -> SqlFactBatch {
    let needs = match compilation.needs() {
        SqlNeedBatch::CatalogRelations(needs) => needs,
        other => panic!("expected catalog needs, got {other:?}"),
    };
    let facts = needs
        .iter()
        .map(|need| CatalogRelationFact::resolved(need, resolve(need)).expect("catalog fact"))
        .collect::<Vec<_>>();
    SqlFactBatch::CatalogRelations(facts.into_boxed_slice())
}

pub(crate) fn complete_with_catalog_for_test(
    request: SqlFinalPlanCompileRequest,
    resolve: fn(&CatalogRelationNeed) -> ResolvedAnalyzerTable,
    sql: &str,
) -> super::super::SqlCompletedPlan {
    let control = SqlCompileControl::unbounded();
    let progress = SqlCompiler::start(request.try_into_completion().unwrap(), &control)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let compilation = incomplete(progress);
    let facts = catalog_facts_with(&compilation, resolve);
    let mut progress = SqlCompiler::finish(compilation, facts, &control)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    loop {
        match progress {
            SqlCompileProgress::Complete(completed) => return completed,
            SqlCompileProgress::Incomplete(compilation) => {
                progress = match compilation.needs() {
                    SqlNeedBatch::Statistics(_) => answer_statistics(compilation),
                    SqlNeedBatch::ConnectorReads(_) => answer_connector(compilation),
                    other => panic!("unexpected observation for {sql}: {other:?}"),
                };
            }
        }
    }
}

pub(super) fn answer_catalog(compilation: SqlCompilation) -> SqlCompileProgress {
    let facts = catalog_facts(&compilation);
    SqlCompiler::finish(compilation, facts, &SqlCompileControl::unbounded()).expect("catalog round")
}

pub(super) fn answer_statistics(compilation: SqlCompilation) -> SqlCompileProgress {
    let needs = match compilation.needs() {
        SqlNeedBatch::Statistics(needs) => needs.to_vec(),
        other => panic!("expected statistics needs, got {other:?}"),
    };
    let facts = needs
        .iter()
        .map(|need| {
            StatisticsFact::try_new(
                need,
                need.metrics().to_vec(),
                DmlStatisticsEvidence::Missing {
                    binding: need.binding(),
                    label: "iceberg.db.orders".to_string(),
                    reason: "test fixture has no statistics".to_string(),
                },
            )
            .expect("statistics fact")
        })
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::Statistics(facts.into_boxed_slice()),
        &SqlCompileControl::unbounded(),
    )
    .expect("statistics round")
}

pub(super) fn answer_connector(compilation: SqlCompilation) -> SqlCompileProgress {
    let needs = match compilation.needs() {
        SqlNeedBatch::ConnectorReads(needs) => needs.to_vec(),
        other => panic!("expected connector needs, got {other:?}"),
    };
    let facts = needs
        .iter()
        .map(|need| {
            ConnectorReadFact::negotiated(need, connector_contract(need))
                .expect("connector read fact")
        })
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::ConnectorReads(facts.into_boxed_slice()),
        &SqlCompileControl::unbounded(),
    )
    .expect("connector round")
}

#[test]
fn ordinary_connector_read_offers_folded_bigint_bound_and_keeps_pruning_residual() {
    use novarocks_connector_types::{Bound, ConnectorValue};

    let control = SqlCompileControl::unbounded();
    let mut request = request(
        installed![Aggregate, Value],
        "SELECT count(*), sum(order_key) FROM orders WHERE order_key >= 199000",
        SqlCompileIntent::Query,
    );
    // The shared fixture disables FoldConstant. Exercise the ordinary
    // folded BIGINT bound here, including the original residual.
    request
        .session
        .optimizer_settings
        .disabled_rules
        .retain(|rule| rule != "FoldConstant");
    let seed = request.try_into_completion().unwrap();
    let catalog = incomplete(SqlCompiler::start(seed, &control).unwrap());
    let statistics = incomplete(answer_catalog(catalog));
    let connector = incomplete(answer_statistics(statistics));
    let SqlNeedBatch::ConnectorReads(needs) = connector.needs() else {
        panic!("expected the ordinary table read");
    };
    let [read] = needs.as_ref() else {
        panic!("expected one connector read");
    };
    let [predicate] = read.predicates() else {
        panic!("BIGINT comparison lost its folded bound before connector negotiation");
    };
    assert!(predicate.exact_eligible());
    assert_eq!(predicate.occurrence().get(), 0);
    let domain = read.filter().summary().domain_for(&0).unwrap();
    assert!(!domain.null_allowed());
    let [range] = domain.values().ranges() else {
        panic!("expected one lower-bounded BIGINT range");
    };
    assert_eq!(
        range.low(),
        &Bound::Inclusive(ConnectorValue::BigInt(199_000))
    );
    assert_eq!(range.high(), &Bound::Unbounded);

    let mut offer = connector_contract(read);
    offer.predicates = Box::from([ConnectorReadPredicateFact::new(
        predicate.occurrence(),
        ScanFilterDecision::PruningOnly,
    )]);
    let fact = ConnectorReadFact::negotiated(read, offer).unwrap();
    let completed = SqlCompiler::finish(
        connector,
        SqlFactBatch::ConnectorReads(Box::from([fact])),
        &control,
    )
    .unwrap()
    .into_complete()
    .unwrap();
    assert!(completed.plan().fragments().values().any(|fragment| {
        fragment.nodes().values().any(|node| {
            let NodeKind::Scan { residuals, .. } = &node.kind else {
                return false;
            };
            residuals.len() == 1
        })
    }));
}

#[test]
fn connector_answer_keeps_the_entire_set_and_independent_pruning_filters() {
    use novarocks_connector_types::ConnectorValue;

    let control = SqlCompileControl::unbounded();
    let mut request = request(
        installed![Aggregate, Value],
        "SELECT count(*) FROM orders WHERE order_key IN (1, 3, 7) AND qty = 11",
        SqlCompileIntent::Query,
    );
    request.session.optimizer_settings.disabled_rules.clear();
    let seed = request.try_into_completion().unwrap();
    let catalog = incomplete(SqlCompiler::start(seed, &control).unwrap());
    let facts = catalog_facts_with(&catalog, |need| {
        let mut table = resolved_table(need).planner;
        let mut qty = table.columns[0].clone();
        qty.name = "qty".into();
        table.columns.push(qty);
        let relation = need.relation();
        ResolvedAnalyzerTable::from_planner(Some(&relation.catalog), &relation.namespace, table)
    });
    let stats = incomplete(SqlCompiler::finish(catalog, facts, &control).unwrap());
    let connector = incomplete(answer_statistics(stats));
    let SqlNeedBatch::ConnectorReads(needs) = connector.needs() else {
        panic!("expected connector reads");
    };
    let [read] = needs.as_ref() else {
        panic!("one table read")
    };
    let occurrences = read
        .predicates()
        .iter()
        .map(|p| p.occurrence().get())
        .collect::<Vec<_>>();
    assert_eq!(occurrences, [0, 1]);
    for (ordinal, expected) in [(0, &[1, 3, 7][..]), (1, &[11][..])] {
        let domain = read.filter().summary().domain_for(&ordinal).unwrap();
        assert!(!domain.null_allowed());
        let points = domain
            .values()
            .ranges()
            .iter()
            .map(|range| range.single_value().unwrap().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            points,
            expected
                .iter()
                .copied()
                .map(ConnectorValue::BigInt)
                .collect::<Vec<_>>()
        );
    }
    let contract = crate::fixtures::projected_read_contract(
        read,
        ScanFilterDecision::PruningOnly,
        Box::default(),
    );
    let fact = ConnectorReadFact::negotiated(read, contract).unwrap();
    assert_eq!(fact.id(), read.id());
    let plan = SqlCompiler::finish(
        connector,
        SqlFactBatch::ConnectorReads(Box::from([fact])),
        &control,
    )
    .unwrap()
    .into_complete()
    .unwrap();
    let residuals = plan
        .plan()
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
        .find_map(|node| match &node.kind {
            NodeKind::Scan { residuals, .. } => Some(residuals),
            _ => None,
        })
        .expect("completed scan");
    assert_eq!(residuals.len(), 2);
    assert_ne!(residuals[0], residuals[1]);
}

#[test]
fn explain_delta_projection_requests_exact_connector_window_without_private_action() {
    for (from, to) in [(0, 0), (7, 11)] {
        let seed = request(installed![Value],
            &format!("SELECT order_key FROM TABLE(__nr_ivm_delta('iceberg.db.orders', {from}, {to})) WHERE order_key > 0"),
            SqlCompileIntent::Explain { level: crate::explain::ExplainLevel::Verbose, analyze: false },
        ).try_into_completion().unwrap();
        let mut progress = SqlCompiler::start(seed, &SqlCompileControl::unbounded()).unwrap();
        loop {
            let compilation = incomplete(progress);
            progress = match compilation.needs() {
                SqlNeedBatch::CatalogRelations(needs) => {
                    let facts = needs
                        .iter()
                        .map(|need| {
                            let mut resolved = resolved_table(need);
                            let metadata = ["_row_id", "_last_updated_sequence_number"]
                                .map(|name| novarocks_catalog_types::schema::ColumnDef {
                                    name: name.into(),
                                    data_type: DataType::Int64,
                                    nullable: false,
                                    write_default: None,
                                    logical_type: None,
                                })
                                .to_vec();
                            resolved.catalog.hidden_columns = metadata.clone();
                            resolved.planner.iceberg_row_lineage_metadata_columns = metadata;
                            CatalogRelationFact::resolved(need, resolved).unwrap()
                        })
                        .collect::<Vec<_>>();
                    SqlCompiler::finish(
                        compilation,
                        SqlFactBatch::CatalogRelations(facts.into_boxed_slice()),
                        &SqlCompileControl::unbounded(),
                    )
                    .expect("catalog round must admit the ordinary delta TVF")
                }
                SqlNeedBatch::Statistics(_) => answer_statistics(compilation),
                SqlNeedBatch::ConnectorReads(needs) => {
                    let [need] = needs.as_ref() else {
                        panic!("one original Delta scan must request connector facts")
                    };
                    assert!(
                        matches!(need.relation(), crate::compiler::ConnectorReadRelationNeed::Delta { from_snapshot_id, to_snapshot_id, .. } if (*from_snapshot_id, *to_snapshot_id) == (from, to))
                    );
                    assert_eq!(need.columns().len(), 1);
                    assert_eq!(need.columns()[0].name(), "order_key");
                    // Even EXPLAIN cannot become Ready until its exact
                    // connector window is admitted. In particular, 0..0
                    // is not an optimizer-authored empty/no-op window.
                    break;
                }
                other => panic!("unexpected delta projection need {other:?}"),
            };
        }
    }
}

#[test]
fn metadata_count_uses_unconstrained_scan_and_plan_dop_with_global_gather() {
    use novarocks_physical_plan::{AggregatePhase, Distribution, NodeKind, Relation};
    let intent = SqlCompileIntent::Explain {
        level: crate::explain::ExplainLevel::Verbose,
        analyze: false,
    };
    let seed = request(
        installed![Aggregate],
        "select count(*) from \"orders$snapshots\"",
        intent,
    )
    .with_catalog_qualifications(crate::compiler::iceberg_metadata_qualifications_for_test(
        "iceberg",
    ))
    .try_into_completion()
    .unwrap();
    let mut progress = SqlCompiler::start(seed, &SqlCompileControl::unbounded()).unwrap();
    let completed = loop {
        match progress {
            SqlCompileProgress::Complete(completed) => break completed,
            SqlCompileProgress::Incomplete(compilation) => {
                progress = match compilation.needs() {
                    SqlNeedBatch::CatalogRelations(_) => answer_catalog(compilation),
                    SqlNeedBatch::Statistics(_) => answer_statistics(compilation),
                    SqlNeedBatch::ConnectorReads(_) => answer_connector(compilation),
                    other => panic!("unexpected metadata count need {other:?}"),
                };
            }
        }
    };
    let plan = completed.plan();
    let (scan_fragment, scan) = plan
        .fragments()
        .values()
        .find_map(|fragment| {
            fragment.nodes().values().find_map(|node| {
                matches!(node.kind, NodeKind::Scan { .. }).then_some((fragment, node))
            })
        })
        .expect("metadata scan");
    let NodeKind::Scan { relation, .. } = &scan.kind else {
        unreachable!()
    };
    let Relation::Metadata(metadata) = relation.as_ref() else {
        panic!("metadata relation must remain explicit")
    };
    assert_eq!(
        metadata.read.relation.kind(),
        novarocks_connector_types::ConnectorReadRelationKind::SystemTable
    );
    assert!(matches!(
        metadata.provided_properties.distribution,
        Distribution::Unconstrained
    ));
    assert_eq!(scan_fragment.dop_domain().max, 8);
    assert!(scan_fragment.nodes().values().any(|node| {
        match &node.kind {
            NodeKind::Aggregate { calls, .. } => calls
                .iter()
                .any(|call| matches!(call.binding.phase, AggregatePhase::Partial)),
            _ => false,
        }
    }));
    let gather = plan
        .edges()
        .values()
        .find(|edge| {
            edge.source.fragment == scan_fragment.id()
                && matches!(edge.partitioning.destination, Distribution::Singleton)
        })
        .expect("metadata partial states must cross a gather boundary");
    let final_fragment = &plan.fragments()[&gather.destination.fragment];
    assert!(final_fragment.nodes().values().any(|node| {
        match &node.kind {
            NodeKind::Aggregate { calls, .. } => calls
                .iter()
                .any(|call| matches!(call.binding.phase, AggregatePhase::Final)),
            _ => false,
        }
    }));
    let verbose = completed.render_explain_lines().unwrap().join("\n");
    assert!(verbose.contains("HASH AGGREGATE"));
    assert!(verbose.contains("EXCHANGE"));
    assert!(!verbose.contains("work-source="));
}

#[test]
fn admitted_session_completion_uses_frozen_settings_for_expression_assignments() {
    let source = "WITH SESSION sql_mode = concat('3', '2') SELECT 1 AS a";
    let query = Box::new(novarocks_sql_parser::parser::parse_query(source).unwrap());
    let mut admitted = request(
        installed![Identity],
        "SELECT 1 AS a",
        SqlCompileIntent::Query,
    );
    admitted.statement = SqlStatementInput::query_with_admitted_session(query);
    admitted.session.sql_semantics = crate::sql_mode::SqlSemanticSettings::default()
        .with_sql_mode(crate::sql_mode::SqlMode::from_assignment("32"));
    let seed = admitted.try_into_completion().unwrap();
    let completed = SqlCompiler::start(seed, &SqlCompileControl::unbounded())
        .unwrap()
        .into_complete()
        .unwrap();
    assert!(matches!(
        completed.display_intent(),
        SqlDisplayIntent::Execute
    ));
    let result = completed.plan().result_port().expect("query result port");
    let [field] = result.fields.as_ref() else {
        panic!("expected one projected column");
    };
    assert_eq!(field.alias.as_deref().unwrap_or(field.name.as_ref()), "a");
}

fn complete_root_intrinsic_fixture(
    sql: &str,
    session_mode: &str,
) -> super::super::SqlCompletedPlan {
    let mut input = request(installed![Numeric, Value], sql, SqlCompileIntent::Query);
    input.session.sql_semantics = input
        .session
        .sql_semantics
        .clone()
        .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(session_mode));
    let mut progress = SqlCompiler::start(
        input.try_into_completion().unwrap(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    loop {
        match progress {
            SqlCompileProgress::Complete(completed) => return completed,
            SqlCompileProgress::Incomplete(compilation) => {
                progress = match compilation.needs() {
                    SqlNeedBatch::CatalogRelations(_) => answer_catalog(compilation),
                    SqlNeedBatch::Statistics(_) => answer_statistics(compilation),
                    SqlNeedBatch::ConnectorReads(_) => answer_connector(compilation),
                    SqlNeedBatch::MaterializedViews(_) => {
                        panic!("fixture disabled optional MV discovery")
                    }
                    SqlNeedBatch::ConnectorRelations(_) => {
                        panic!("root fixture has no relation provider")
                    }
                    SqlNeedBatch::ConnectorInputs { .. } => {
                        panic!("root intrinsic fixture has no system tables")
                    }
                    SqlNeedBatch::RelationAccess { .. }
                    | SqlNeedBatch::RelationArguments(_)
                    | SqlNeedBatch::TableChanges(_) => {
                        panic!("root intrinsic fixture has no table arguments")
                    }
                };
            }
        }
    }
}

#[test]
fn completed_casts_and_standard_arithmetic_do_not_consume_legacy_root_modes() {
    use novarocks_expression_types::ExprKind;
    use novarocks_scalar_types::{OperatorFunction, TrinoCastMode};

    let ordinary = "SELECT order_key + 1 AS a, CAST(order_key AS DECIMAL(18,6)) AS d FROM orders";
    for (mode, sql) in [
        ("32", ordinary),
        ("ALLOW_THROW_EXCEPTION", ordinary),
        ("ERROR_IF_OVERFLOW", ordinary),
        ("ALLOW_THROW_EXCEPTION,ERROR_IF_OVERFLOW", ordinary),
        (
            "ALLOW_THROW_EXCEPTION",
            "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT order_key + 1 AS a, CAST(order_key AS DECIMAL(18,6)) AS d FROM orders",
        ),
        (
            "ERROR_IF_OVERFLOW",
            "WITH SESSION sql_mode = 'ALLOW_THROW_EXCEPTION' SELECT order_key + 1 AS a, CAST(order_key AS DECIMAL(18,6)) AS d FROM orders",
        ),
    ] {
        let completed = complete_root_intrinsic_fixture(sql, mode);
        let plan = completed.plan();
        assert!(plan.parameters().entries().is_empty());
        let mut arithmetic = 0;
        let mut casts = 0;
        for fragment in plan.fragments().values() {
            for expression in fragment
                .nodes()
                .values()
                .filter_map(|node| node.expressions.as_ref())
                .flat_map(|unit| unit.definitions())
            {
                match &expression.kind {
                    ExprKind::FunctionCall { function, .. }
                        if OperatorFunction::from_function_id(&function.function_id)
                            == Some(OperatorFunction::Add) =>
                    {
                        arithmetic += 1;
                    }
                    ExprKind::Cast {
                        cast_mode: TrinoCastMode::Explicit,
                        ..
                    } => casts += 1,
                    _ => {}
                }
            }
        }
        assert!(arithmetic > 0, "column arithmetic must not be folded away");
        assert!(casts > 0, "column conversion must retain its actual cast");
    }
}

#[test]
fn completed_derived_cast_keeps_its_mode_without_a_legacy_parameter() {
    use novarocks_expression_types::ExprKind;
    use novarocks_scalar_types::{OperatorFunction, TrinoCastMode};

    let completed = complete_root_intrinsic_fixture(
        "SELECT x + 1 AS a FROM (SELECT CAST(order_key AS DECIMAL(18,6)) AS x FROM orders) s",
        "ALLOW_THROW_EXCEPTION",
    );
    let plan = completed.plan();
    assert!(plan.parameters().entries().is_empty());
    let mut saw_root_arithmetic = false;
    let mut saw_nested_cast = false;
    for fragment in plan.fragments().values() {
        for expression in fragment
            .nodes()
            .values()
            .filter_map(|node| node.expressions.as_ref())
            .flat_map(|unit| unit.definitions())
        {
            match &expression.kind {
                ExprKind::FunctionCall { function, .. }
                    if OperatorFunction::from_function_id(&function.function_id)
                        == Some(OperatorFunction::Add) =>
                {
                    saw_root_arithmetic = true;
                }
                ExprKind::Cast {
                    cast_mode: TrinoCastMode::Explicit,
                    ..
                } => {
                    saw_nested_cast = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_root_arithmetic);
    assert!(saw_nested_cast);
}

#[test]
fn completed_plans_without_intrinsic_consumers_do_not_invent_an_allow_parameter() {
    for mode in ["32", "ALLOW_THROW_EXCEPTION"] {
        for sql in ["SELECT 1", "SELECT order_key FROM orders"] {
            let completed = complete_root_intrinsic_fixture(sql, mode);
            let plan = completed.plan();
            assert!(plan.parameters().entries().is_empty());
        }
    }
}

#[test]
fn catalog_resume_observes_invocation_cancellation() {
    let seed = request(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");
    let compilation = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let facts = catalog_facts(&compilation);
    let control = SqlCompileControl::new(
        None,
        Arc::new(CancelOnSecondObservation(AtomicUsize::new(0))),
    );

    assert!(matches!(
        SqlCompiler::finish(compilation, facts, &control),
        Err(SqlCompileProgressError::Compile(SqlCompileError::Cancelled))
    ));
}

#[test]
fn catalog_resume_observes_invocation_deadline() {
    let seed = request(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");
    let compilation = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let facts = catalog_facts(&compilation);
    let control = SqlCompileControl::new(
        Some(Instant::now() + Duration::from_millis(50)),
        Arc::new(DelayOnSecondObservation(AtomicUsize::new(0))),
    );

    assert!(matches!(
        SqlCompiler::finish(compilation, facts, &control),
        Err(SqlCompileProgressError::Compile(
            SqlCompileError::DeadlineExceeded
        ))
    ));
}

// Counters represent observation-port invocations, driven by the real
// completion need batches rather than a duplicate eligibility predicate.
fn complete_base_query_with_counters(
    mut progress: SqlCompileProgress,
    discovery_calls: &AtomicUsize,
    target_catalog_reads: &AtomicUsize,
) {
    loop {
        let compilation = match progress {
            SqlCompileProgress::Complete(_) => break,
            SqlCompileProgress::Incomplete(compilation) => compilation,
        };
        progress = match compilation.needs() {
            SqlNeedBatch::MaterializedViews(_) => {
                discovery_calls.fetch_add(1, Ordering::AcqRel);
                panic!("unsupported consumer must not request optional MV discovery");
            }
            SqlNeedBatch::CatalogRelations(needs) => {
                for need in needs {
                    if need.relation().table != "orders" {
                        target_catalog_reads.fetch_add(1, Ordering::AcqRel);
                        panic!("unavailable optional MV relation must not block the base query");
                    }
                }
                answer_catalog(compilation)
            }
            SqlNeedBatch::Statistics(_) => answer_statistics(compilation),
            SqlNeedBatch::ConnectorReads(_) => answer_connector(compilation),
            SqlNeedBatch::ConnectorRelations(_) => {
                panic!("base fixture has no relation provider")
            }
            SqlNeedBatch::ConnectorInputs { .. } => {
                panic!("base query fixture has no system tables")
            }
            SqlNeedBatch::RelationAccess { .. }
            | SqlNeedBatch::RelationArguments(_)
            | SqlNeedBatch::TableChanges(_) => {
                panic!("base query fixture has no table arguments")
            }
        };
    }
}

#[test]
fn unsupported_caller_never_discovers_optional_mv_definitions() {
    use crate::sql_mode::SqlMode;
    for (sql, connection_mode) in [
        ("SELECT order_key FROM orders", "ERROR_IF_OVERFLOW"),
        (
            "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT order_key FROM orders",
            "32",
        ),
        (
            "SELECT order_key FROM orders UNION ALL SELECT order_key FROM orders",
            "ERROR_IF_OVERFLOW",
        ),
        (
            "SELECT order_key FROM (SELECT order_key FROM orders) d",
            "ERROR_IF_OVERFLOW",
        ),
    ] {
        let mut request = request_with_mv(installed![Identity], sql, SqlCompileIntent::Query, true);
        request.session.sql_semantics = request
            .session
            .sql_semantics
            .clone()
            .with_sql_mode(SqlMode::from_assignment(connection_mode));
        let seed = request.try_into_completion().expect("eligible base query");
        let discovery_calls = AtomicUsize::new(0);
        let target_catalog_reads = AtomicUsize::new(0);
        complete_base_query_with_counters(
            SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
                .expect("start base query"),
            &discovery_calls,
            &target_catalog_reads,
        );
        assert_eq!(
            discovery_calls.load(Ordering::Acquire),
            0,
            "an unrelated bad MV cannot be observed for this query"
        );
        assert_eq!(target_catalog_reads.load(Ordering::Acquire), 0);
    }
}

#[test]
fn analysis_failure_precedes_optional_mv_discovery() {
    let request = request_with_mv(
        installed![Identity],
        "SELECT nonexistent FROM orders",
        SqlCompileIntent::Query,
        true,
    );
    let control = SqlCompileControl::unbounded();
    let catalog =
        incomplete(SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap());
    let facts = catalog_facts(&catalog);
    assert!(SqlCompiler::finish(catalog, facts, &control).is_err());
}

#[test]
fn modern_root_preserves_mv_discovery_across_query_shapes() {
    use crate::sql_mode::SqlMode;
    for (sql, connection_mode) in [
        (
            "WITH SESSION sql_mode = 32 SELECT order_key FROM orders",
            "ERROR_IF_OVERFLOW",
        ),
        (
            "SELECT order_key FROM orders UNION ALL SELECT order_key FROM orders",
            "32",
        ),
        (
            "SELECT order_key FROM (SELECT order_key FROM orders) d",
            "32",
        ),
        (
            "WITH d AS (SELECT order_key FROM orders) SELECT order_key FROM d",
            "32",
        ),
    ] {
        let mut request = request_with_mv(installed![Identity], sql, SqlCompileIntent::Query, true);
        request.session.sql_semantics = request
            .session
            .sql_semantics
            .clone()
            .with_sql_mode(SqlMode::from_assignment(connection_mode));
        let seed = request.try_into_completion().unwrap();
        let compilation = incomplete(
            SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded()).unwrap(),
        );
        let compilation = incomplete(answer_catalog(compilation));
        assert!(matches!(
            compilation.needs(),
            SqlNeedBatch::MaterializedViews(_)
        ));
    }
}

#[test]
fn stored_unsupported_definition_never_requests_optional_target_catalog() {
    use super::super::mv_rewrite::{
        SqlMvDefinitionResolutionContext, SqlMvRelationOccurrenceId, SqlMvRewriteBaseTableFacts,
        SqlMvRewriteSourceOccurrenceFacts,
    };
    let seed = request_with_mv(
        installed![Identity],
        "SELECT order_key FROM orders",
        SqlCompileIntent::Query,
        true,
    )
    .try_into_completion()
    .unwrap();
    let mv = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded()).unwrap(),
    );
    let mv = incomplete(answer_catalog(mv));
    let need = match mv.needs() {
        SqlNeedBatch::MaterializedViews(needs) => needs[0].clone(),
        other => panic!("modern query retains MV discovery, got {other:?}"),
    };
    let discovery_calls = AtomicUsize::new(0);
    discovery_calls.fetch_add(1, Ordering::AcqRel);
    let table = novarocks_catalog_types::naming::TableIdentity {
        catalog: "iceberg".to_string(),
        namespace: "db".to_string(),
        table: "orders".to_string(),
    };
    let query = novarocks_sql_parser::parser::parse_query(
        "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT order_key FROM orders",
    )
    .unwrap();
    let definition = SqlMvRewriteDefinitionFacts::try_new(
        crate::compiler::MvIdentity::new(
            novarocks_connector_types::CatalogName::parse("iceberg").unwrap(),
            [91; 16],
        ),
        [11; 32],
        query,
        SqlMvDefinitionResolutionContext::try_new("iceberg".to_string(), "db".to_string()).unwrap(),
        "iceberg".to_string(),
        Some(novarocks_catalog_types::naming::TableIdentity {
            table: "missing_mv_target".to_string(),
            ..table.clone()
        }),
        vec![
            SqlMvRewriteSourceOccurrenceFacts::try_new(
                SqlMvRelationOccurrenceId::new(0),
                table,
                "orders".to_string(),
                None,
                SqlMvRewriteBaseTableFacts::unavailable("no publication".to_string()),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let progress = SqlCompiler::finish(
        mv,
        SqlFactBatch::MaterializedViews(Box::from([MaterializedViewFact::observed(
            &need,
            Box::from([definition]),
        )])),
        &SqlCompileControl::unbounded(),
    )
    .expect("stored unsupported candidate must not fail base query");
    let target_catalog_reads = AtomicUsize::new(0);
    complete_base_query_with_counters(progress, &discovery_calls, &target_catalog_reads);
    assert_eq!(
        discovery_calls.load(Ordering::Acquire),
        1,
        "modern discovery policy is unchanged"
    );
    assert_eq!(
        target_catalog_reads.load(Ordering::Acquire),
        0,
        "no optional target read before late eligibility diagnostic"
    );
}

#[test]
fn materialized_view_enabled_external_read_completes_in_three_exact_rounds() {
    let seed = request_with_mv(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Query,
        true,
    )
    .try_into_completion()
    .expect("completion seed");
    let mv = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let mv = incomplete(answer_catalog(mv));
    let mv_need = match mv.needs() {
        SqlNeedBatch::MaterializedViews(needs) if needs.len() == 1 => needs[0].clone(),
        other => panic!("expected one MV need, got {other:?}"),
    };
    let connector = incomplete(
        SqlCompiler::finish(
            mv,
            SqlFactBatch::MaterializedViews(Box::from([MaterializedViewFact::missing(
                &mv_need,
                "no matching MV",
            )
            .expect("missing MV fact")])),
            &SqlCompileControl::unbounded(),
        )
        .expect("MV round"),
    );
    let completed = answer_connector(connector);
    assert!(matches!(completed, SqlCompileProgress::Complete(_)));
}

#[test]
fn materialized_view_disabled_external_read_completes_in_two_exact_rounds() {
    let seed = request(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");
    let catalog = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let connector = incomplete(answer_catalog(catalog));

    let completed = answer_connector(connector);

    assert!(matches!(completed, SqlCompileProgress::Complete(_)));
}

#[test]
fn self_join_preserves_two_occurrences_for_one_connector_reference() {
    let seed = request(
        installed![Value],
        "select lhs.order_key from orders lhs join orders rhs on lhs.order_key = rhs.order_key",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");
    let catalog = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let statistics = incomplete(answer_catalog(catalog));
    let connector = incomplete(answer_statistics(statistics));
    let connector_needs = match connector.needs() {
        SqlNeedBatch::ConnectorReads(needs) => needs,
        other => panic!("expected connector needs, got {other:?}"),
    };
    assert_eq!(connector_needs.len(), 2);
    assert_eq!(connector_needs[0].binding(), connector_needs[1].binding());
    assert_ne!(
        connector_needs[0].occurrence(),
        connector_needs[1].occurrence(),
        "self-join reads need distinct query-local occurrence identities"
    );
    let replayed_occurrences = match connector.needs() {
        SqlNeedBatch::ConnectorReads(needs) => needs
            .iter()
            .map(ConnectorReadNeed::occurrence)
            .collect::<Vec<_>>(),
        other => panic!("expected connector needs on replay, got {other:?}"),
    };
    assert_eq!(
        replayed_occurrences,
        connector_needs
            .iter()
            .map(ConnectorReadNeed::occurrence)
            .collect::<Vec<_>>(),
        "replaying the same continuation must preserve occurrence identities"
    );

    let completed = answer_connector(connector)
        .into_complete()
        .expect("repeated relation completes");
    let scans = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::Scan {
                occurrence,
                relation,
                ..
            } => Some((*occurrence, relation.read().clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(scans.len(), 2);
    assert_ne!(scans[0].0, scans[1].0);
    assert_eq!(
        scans[0].1, scans[1].1,
        "occurrence identity must not split a reusable connector relation identity"
    );
}

#[test]
fn finalized_connector_reads_reject_one_occurrence_across_distinct_bindings() {
    let seed = request(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");
    let catalog = incomplete(
        SqlCompiler::start(seed, &crate::compiler::SqlCompileControl::unbounded())
            .expect("catalog need"),
    );
    let connector = incomplete(answer_catalog(catalog));
    let original = match connector.needs() {
        SqlNeedBatch::ConnectorReads(needs) => needs[0].clone(),
        other => panic!("expected connector needs, got {other:?}"),
    };
    let conflicting = ConnectorReadNeed::try_new(
        CompileNeedId::new(99),
        original.occurrence(),
        SqlTableBindingId::new_for_test(99),
        original.relation().clone(),
        original.columns().to_vec(),
        original.predicates().to_vec(),
        original.limit(),
    )
    .expect("conflicting test need");
    let original_fact =
        ConnectorReadFact::negotiated(&original, connector_contract(&original)).unwrap();
    let conflicting_fact =
        ConnectorReadFact::negotiated(&conflicting, connector_contract(&conflicting)).unwrap();

    assert!(matches!(
        FinalizedConnectorReadSet::try_from_facts([
            original_fact,
            conflicting_fact,
        ]),
        Err(SqlCompileError::Compilation(message))
            if message.contains("repeat scan occurrence")
    ));
}

pub(super) fn available_statistics_evidence(rows: u64) -> DmlStatisticsEvidence {
    available_statistics_evidence_with_average_size(rows, None)
}

fn available_statistics_evidence_with_average_size(
    rows: u64,
    average_size: Option<f64>,
) -> DmlStatisticsEvidence {
    use novarocks_connector_types::{
        StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision, StatisticsMetric,
        StatisticsMetricObservation, StatisticsMetricSource, StatisticsMetricState,
        StatisticsMetricValue, StatisticsNumericNature, StatisticsRowCoverage,
    };
    let basis = StatisticsDataVersion::new(bytes::Bytes::from_static(b"frozen-data"));
    let mut metrics = std::collections::BTreeMap::from([(
        StatisticsMetric::RowCount,
        StatisticsMetricState::Available(StatisticsMetricObservation::new(
            StatisticsMetricValue::U64(rows),
            basis.clone(),
            StatisticsMetricSource::CurrentManifest,
            StatisticsNumericNature::Exact,
        )),
    )]);
    if let Some(width) = average_size {
        metrics.insert(
            StatisticsMetric::AverageSize {
                column: "order_key".into(),
            },
            StatisticsMetricState::Available(StatisticsMetricObservation::new(
                StatisticsMetricValue::F64(width),
                basis.clone(),
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::TwoSidedApproximate,
            )),
        );
    }
    DmlStatisticsEvidence::Available {
        binding: SqlTableBindingId::new_for_test(41),
        label: "iceberg.db.orders".to_string(),
        columns: vec![novarocks_catalog_types::schema::ColumnDef {
            name: "order_key".to_string(),
            data_type: DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        }],
        evidence: StatisticsEvidence::try_new(
            basis.clone(),
            StatisticsEvidenceRevision::new(bytes::Bytes::from_static(b"frozen-revision")),
            StatisticsRowCoverage::AllVisibleRows,
            metrics,
        )
        .expect("frozen row count"),
    }
}

pub(super) fn answer_exact_statistics(
    compilation: SqlCompilation,
    rows: u64,
) -> SqlCompileProgress {
    answer_frozen_statistics(compilation, available_statistics_evidence(rows))
}

fn answer_frozen_statistics(
    compilation: SqlCompilation,
    frozen: DmlStatisticsEvidence,
) -> SqlCompileProgress {
    let needs = match compilation.needs() {
        SqlNeedBatch::Statistics(needs) => needs.to_vec(),
        other => panic!("expected statistics needs, got {other:?}"),
    };
    let facts = needs
        .iter()
        .map(|need| frozen_statistics_fact(need, frozen.clone()))
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::Statistics(facts.into_boxed_slice()),
        &SqlCompileControl::unbounded(),
    )
    .expect("statistics round")
}

fn frozen_statistics_fact(need: &StatisticsNeed, frozen: DmlStatisticsEvidence) -> StatisticsFact {
    use novarocks_connector_types::{
        StatisticsMetricState, StatisticsMissing, StatisticsMissingKind,
    };
    let DmlStatisticsEvidence::Available {
        binding,
        label,
        columns,
        evidence,
    } = frozen
    else {
        unreachable!()
    };
    assert_eq!(need.binding(), binding);
    // Answer exactly the requested metrics; unavailable column metrics
    // remain missing instead of borrowing defaults from another query.
    let metrics = need
        .metrics()
        .iter()
        .map(|metric| {
            (
                metric.clone(),
                evidence.metrics().get(metric).cloned().unwrap_or_else(|| {
                    StatisticsMetricState::Missing(StatisticsMissing {
                        kind: StatisticsMissingKind::NotCollected,
                        message: "not part of the frozen fixture".into(),
                    })
                }),
            )
        })
        .collect();
    let answer = novarocks_connector_types::StatisticsEvidence::try_new(
        evidence.data_version().clone(),
        evidence.evidence_revision().clone(),
        evidence.row_coverage(),
        metrics,
    )
    .expect("complete requested metrics");
    StatisticsFact::try_new(
        need,
        need.metrics().to_vec(),
        DmlStatisticsEvidence::Available {
            binding,
            label,
            columns,
            evidence: answer,
        },
    )
    .expect("statistics fact")
}

pub(super) fn complete_with_exact_statistics(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    rows: u64,
) -> crate::compiler::SqlCompletedPlan {
    let catalog = incomplete(
        SqlCompiler::start(
            request(authors, sql, intent)
                .try_into_completion()
                .expect("completion seed"),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("catalog need"),
    );
    let step = incomplete(answer_catalog(catalog));
    let connector = if matches!(step.needs(), SqlNeedBatch::Statistics(_)) {
        incomplete(answer_exact_statistics(step, rows))
    } else {
        step
    };
    answer_connector(connector)
        .into_complete()
        .expect("completed plan")
}

// SQL owner regression for a real DISTINCT/Rows TopN compilation refusal.
// The oracle is the existing complete-group contract, rather than
// an optimizer node count. Inputs are the original nullable Int8/Int16
// columns and DOP 2; row count 30_004 follows the original fixture inserts,
// while uncollected column metrics remain explicitly Missing. Connector
// properties are unconstrained. This pure component owns no external
// resources, needs no cleanup, and runs in the short SQL owner test lane
// whenever DISTINCT/TopN planning changes. The offset query below is a
// derived two-column boundary, not the original ten-column query 114.
fn distinct_rows_topn_stages_fixture(
    sql: &str,
    estimates: bool,
) -> Result<SqlCompileProgress, super::super::SqlCompileProgressError> {
    let columns = vec![
        novarocks_catalog_types::schema::ColumnDef {
            name: "c1".into(),
            data_type: DataType::Int8,
            nullable: true,
            write_default: None,
            logical_type: None,
        },
        novarocks_catalog_types::schema::ColumnDef {
            name: "c2".into(),
            data_type: DataType::Int16,
            nullable: true,
            write_default: None,
            logical_type: None,
        },
    ];
    let intent = if estimates {
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Verbose,
            analyze: false,
        }
    } else {
        SqlCompileIntent::Query
    };
    let mut input = request(installed![Value], sql, intent);
    input.dop_domain.requested = 2;
    input.dop_domain.domain = PipelineDopDomain {
        min: 2,
        max: 2,
        requires_power_of_two: true,
    };
    let control = SqlCompileControl::unbounded();
    let catalog = incomplete(SqlCompiler::start(
        input.try_into_completion().unwrap(),
        &control,
    )?);
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        panic!("expected catalog needs");
    };
    let facts = needs
        .iter()
        .map(|need| {
            let relation = need.relation();
            assert_eq!(relation.table, "all_numbers_t0");
            let mut table = resolved_table(need).planner;
            table.columns = columns.clone();
            CatalogRelationFact::resolved(
                need,
                ResolvedAnalyzerTable::from_planner(
                    Some(&relation.catalog),
                    &relation.namespace,
                    table,
                ),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let statistics = incomplete(SqlCompiler::finish(
        catalog,
        SqlFactBatch::CatalogRelations(facts.into_boxed_slice()),
        &control,
    )?);
    // The explicit estimates lane retains the exact historical evidence.
    // A mandatory sender alone does not require the query to load it.
    let connector = if estimates {
        let mut frozen = available_statistics_evidence(30_004);
        let DmlStatisticsEvidence::Available {
            label,
            columns: statistics_columns,
            ..
        } = &mut frozen
        else {
            unreachable!();
        };
        *label = "iceberg.db.all_numbers_t0".into();
        *statistics_columns = columns;
        incomplete(answer_frozen_statistics(statistics, frozen))
    } else {
        statistics
    };
    let SqlNeedBatch::ConnectorReads(needs) = connector.needs() else {
        panic!("expected connector needs");
    };
    let facts = needs
        .iter()
        .map(|need| ConnectorReadFact::negotiated(need, connector_contract(need)).unwrap())
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        connector,
        SqlFactBatch::ConnectorReads(facts.into_boxed_slice()),
        &control,
    )
}

// SQL owner regression for complete-key state TopN authorship.
// The original all_t0 declares all 24 columns; its three key columns are
// nullable Int8/Int16/Int32 and the three inserts declare 30_002 rows.
// Uncollected metrics remain Missing. This pure completion fixture owns
// no external resource and needs no cleanup. Run in the short SQL owner
// lane when grouped TopN authorship changes. The inner query is a separate
// compilation assertion, not evidence that the outer MD5 query executed.
// The oracle checks new Intermediate state identities, unchanged complete
// keys/bindings, and the same captured producer request; old Rows fixtures
// cannot exercise this state lifecycle. The runtime owns actual result/exit proof.
fn grouped_state_topn_stages_fixture(
    sql: &str,
) -> Result<SqlCompileProgress, super::super::SqlCompileProgressError> {
    grouped_state_topn_stages_fixture_with_disabled(sql, false)
}

fn grouped_state_topn_stages_fixture_with_disabled(
    sql: &str,
    disable_preagg: bool,
) -> Result<SqlCompileProgress, super::super::SqlCompileProgressError> {
    grouped_state_topn_stages_fixture_with_options(sql, disable_preagg, &[])
}

fn grouped_state_topn_stages_fixture_with_observed_metrics(
    sql: &str,
    additional_metrics: &[(&str, u64, f64, f64)],
) -> Result<SqlCompileProgress, super::super::SqlCompileProgressError> {
    grouped_state_topn_stages_fixture_with_options(sql, false, additional_metrics)
}

fn grouped_state_topn_stages_fixture_with_options(
    sql: &str,
    disable_preagg: bool,
    additional_metrics: &[(&str, u64, f64, f64)],
) -> Result<SqlCompileProgress, super::super::SqlCompileProgressError> {
    use arrow::datatypes::TimeUnit;
    use novarocks_catalog_types::schema::{ColumnDef, SqlType};

    let declarations = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH),
        DataType::Date32,
        DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Utf8,
        DataType::Utf8,
        DataType::Utf8,
        DataType::Float32,
        DataType::Float64,
    ];
    let columns = declarations
        .iter()
        .cycle()
        .take(24)
        .enumerate()
        .map(|(ordinal, ty)| ColumnDef {
            name: format!("c{}", ordinal + 1),
            data_type: ty.clone(),
            nullable: ordinal < 12,
            write_default: None,
            logical_type: matches!(ordinal, 4 | 16).then_some(SqlType::LargeInt),
        })
        .collect::<Vec<_>>();
    let mut input = request(installed![Text, Aggregate], sql, SqlCompileIntent::Query);
    if disable_preagg {
        input
            .session
            .optimizer_settings
            .disabled_rules
            .push("PushDownTopNToPreAgg".into());
    }
    input.dop_domain.requested = 2;
    input.dop_domain.domain = PipelineDopDomain {
        min: 2,
        max: 2,
        requires_power_of_two: true,
    };
    let control = SqlCompileControl::unbounded();
    let catalog = incomplete(SqlCompiler::start(
        input.try_into_completion().unwrap(),
        &control,
    )?);
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        panic!("expected catalog needs");
    };
    let facts = needs
        .iter()
        .map(|need| {
            let relation = need.relation();
            assert_eq!(relation.table, "all_t0");
            let mut table = resolved_table(need).planner;
            table.columns = columns.clone();
            CatalogRelationFact::resolved(
                need,
                ResolvedAnalyzerTable::from_planner(
                    Some(&relation.catalog),
                    &relation.namespace,
                    table,
                ),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let statistics = incomplete(SqlCompiler::finish(
        catalog,
        SqlFactBatch::CatalogRelations(facts.into_boxed_slice()),
        &control,
    )?);
    let SqlNeedBatch::Statistics(needs) = statistics.needs() else {
        panic!("expected statistics needs");
    };
    assert_eq!(needs.len(), 1);
    let mut frozen = available_statistics_evidence(30_002);
    let DmlStatisticsEvidence::Available {
        binding,
        label,
        columns: statistics_columns,
        evidence,
        ..
    } = &mut frozen
    else {
        unreachable!();
    };
    *binding = needs[0].binding();
    *label = "iceberg.db.all_t0".into();
    *statistics_columns = columns;
    // Historical evidence-model key metrics captured after three INSERTs,
    // before TRC-5d2 retired their SQL projection. These are explicit inputs.
    // Missing bounds and other omitted metrics stay explicitly Missing.
    use novarocks_connector_types::{
        StatisticsEvidence, StatisticsMetricObservation, StatisticsMetricSource,
        StatisticsMetricState, StatisticsMetricValue, StatisticsNumericNature,
    };
    let mut metrics = evidence.metrics().clone();
    for (column, nulls, average_size, ndv) in [
        ("c1", 10_801, 0.7430171321911873, 129.0),
        ("c2", 1, 1.230151323245117, 201.0),
        ("c3", 1, 1.230151323245117, 201.0),
    ]
    .into_iter()
    .chain(additional_metrics.iter().copied())
    {
        for (metric, value, source, nature) in [
            (
                StatisticsMetric::NullCount {
                    column: column.into(),
                },
                StatisticsMetricValue::U64(nulls),
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::Exact,
            ),
            (
                StatisticsMetric::AverageSize {
                    column: column.into(),
                },
                StatisticsMetricValue::F64(average_size),
                StatisticsMetricSource::CurrentManifest,
                StatisticsNumericNature::TwoSidedApproximate,
            ),
            (
                StatisticsMetric::ThetaNdv {
                    column: column.into(),
                },
                StatisticsMetricValue::F64(ndv),
                StatisticsMetricSource::ConnectorArtifact,
                StatisticsNumericNature::TwoSidedApproximate,
            ),
        ] {
            metrics.insert(
                metric,
                StatisticsMetricState::Available(StatisticsMetricObservation::new(
                    value,
                    evidence.data_version().clone(),
                    source,
                    nature,
                )),
            );
        }
    }
    *evidence = StatisticsEvidence::try_new(
        evidence.data_version().clone(),
        evidence.evidence_revision().clone(),
        evidence.row_coverage(),
        metrics,
    )
    .unwrap();
    let connector = incomplete(answer_frozen_statistics(statistics, frozen));
    let SqlNeedBatch::ConnectorReads(needs) = connector.needs() else {
        panic!("expected connector needs");
    };
    let facts = needs
        .iter()
        .map(|need| ConnectorReadFact::negotiated(need, connector_contract(need)).unwrap())
        .collect::<Vec<_>>();
    SqlCompiler::finish(
        connector,
        SqlFactBatch::ConnectorReads(facts.into_boxed_slice()),
        &control,
    )
}

#[test]
fn ordered_aggregate_topn_compile_preserves_exact_endpoints() {
    let suite =
        include_str!("../../../../../../tests/sql/correctness/aggregate/sql/compressed_key.sql");
    let original = suite
        .split("-- query 140\n")
        .nth(1)
        .expect("original query 140 is present")
        .split("-- query 141\n")
        .next()
        .expect("original query 140 body is present")
        .trim()
        .strip_prefix("USE ${case_db};")
        .expect("original query 140 selects its case namespace")
        .trim()
        .strip_suffix(';')
        .expect("the source contains one terminated query");
    // SQL owns this component regression; no external resource is used.
    // Historical source statistics select a real preaggregation path, not
    // a forced physical winner. Verify the actual filter and endpoints,
    // since a successful compilation with no filter misses the regression.
    let observed_c9 = [("c9", 2, 10.140857276181588, 30_002.0)];
    type LaneObservation = (&'static str, u64, f64, f64);
    type StatisticsLane<'a> = (&'static str, &'a [LaneObservation]);
    let lanes: [StatisticsLane<'_>; 2] = [("Missing", &[]), ("HistoricalC9", &observed_c9)];
    for (statistics, metrics) in lanes {
        {
            for (label, sql) in [
                (
                    "inner-140",
                    "SELECT c9, COUNT(*) AS cnt FROM all_t0 GROUP BY c9 ORDER BY c9 LIMIT 100",
                ),
                ("original-140", original),
            ] {
                let progress =
                    grouped_state_topn_stages_fixture_with_observed_metrics(sql, metrics)
                        .unwrap_or_else(|error| {
                            panic!("{statistics} compiled {label}: {error:#?}")
                        });
                let SqlCompileProgress::Complete(completed) = progress else {
                    panic!("unresolved completion needs for {statistics} compiled {label}");
                };
                let owner = completed.into_plan();
                let plan = owner.plan();
                if metrics.is_empty() {
                    assert!(plan.runtime_filters().is_empty(), "compiled {label}");
                    continue;
                }
                use novarocks_physical_plan::{
                    AggregateGrouping, NodeKind, RuntimeFilterConsumerTarget, RuntimeFilterDomain,
                    RuntimeFilterProducerTarget, TopNReduction,
                };
                assert_eq!(plan.runtime_filters().len(), 1, "compiled {label}");
                let filter = plan.runtime_filters().values().next().unwrap();
                let RuntimeFilterDomain::Ordered { key, inclusive, .. } = &filter.domain else {
                    panic!("expected the original ordered domain");
                };
                assert!(*inclusive);
                assert_eq!(key.ty.data_type(), &DataType::Utf8);
                assert!(key.ty.nullable());
                assert_eq!(filter.consumers.len(), 1);
                let producer = &filter.producer;
                let fragment = &plan.fragments()[&producer.endpoint.fragment];
                let aggregate = &fragment.nodes()[&producer.endpoint.node];
                let NodeKind::Aggregate {
                    grouping,
                    group_by,
                    calls,
                    ..
                } = &aggregate.kind
                else {
                    panic!("producer must remain on its original aggregate");
                };
                assert!(!calls.is_empty());
                assert_eq!(group_by.len(), 1);
                assert_eq!(
                    fragment
                        .root_expression(aggregate.id, group_by[0].0)
                        .unwrap()
                        .ty,
                    key.ty
                );
                let RuntimeFilterProducerTarget::AggregateTopNKey {
                    topn,
                    limit,
                    offset,
                    ..
                } = producer.target
                else {
                    panic!("expected the original Aggregate TopN target");
                };
                assert_eq!(limit, 100);
                assert_eq!(offset, 0);
                let parent = &fragment.nodes()[&topn];
                assert_eq!(parent.inputs.as_ref(), &[aggregate.id]);
                let NodeKind::TopN { reduction, .. } = &parent.kind else {
                    panic!("expected the exact parent TopN");
                };
                let consumer = &filter.consumers[0];
                assert!(matches!(
                    consumer.target,
                    RuntimeFilterConsumerTarget::AggregateTopNScan
                ));
                let scan_fragment = &plan.fragments()[&consumer.endpoint.fragment];
                let scan = &scan_fragment.nodes()[&consumer.endpoint.node];
                assert!(matches!(scan.kind, NodeKind::Scan { .. }));
                {
                    assert_eq!(*grouping, AggregateGrouping::Partial);
                    assert!(matches!(reduction, TopNReduction::GroupedStates { .. }));
                    assert_eq!(consumer.endpoint.fragment, producer.endpoint.fragment);
                    assert_eq!(aggregate.inputs.as_ref(), &[scan.id]);
                    assert_eq!(producer.endpoint.values, consumer.endpoint.values);
                }
            }
        }
    }
}

fn assert_grouped_state_topn_stages() {
    let queries = [
        (
            "inner",
            "SELECT c1,c2,c3,COUNT(*) AS cnt FROM all_t0 GROUP BY c1,c2,c3 ORDER BY c1,c2,c3 LIMIT 100",
        ),
        (
            "ordered-listagg",
            "WITH result AS (SELECT c1,c2,c3,COUNT(*) AS cnt FROM all_t0 GROUP BY c1,c2,c3 ORDER BY c1,c2,c3 LIMIT 100) SELECT 'Test Case 39' AS test_name, LOWER(TO_HEX(MD5(TO_UTF8(LISTAGG(CAST(c1 AS VARCHAR), ':') WITHIN GROUP (ORDER BY c1, c2, c3))))) AS result_hash FROM result",
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql) in queries {
        match grouped_state_topn_stages_fixture(sql) {
            Ok(SqlCompileProgress::Complete(completed)) => {
                let owner = completed.into_plan();
                if label == "inner" {
                    assert_grouped_state_topn_sources(&owner);
                } else {
                    assert_complete_group_topn_sources(&owner);
                }
            }
            Ok(SqlCompileProgress::Incomplete(_)) => {
                failures.push(format!("{label}: unresolved completion needs"));
            }
            Err(error) => failures.push(format!("{label}: {error:?}")),
        }
    }
    assert!(failures.is_empty(), "compiled: {failures:?}");
}

fn assert_complete_group_topn_sources(owner: &super::super::SqlAuthoredPhysicalPlan) {
    use novarocks_physical_plan::{AggregateGrouping, NodeKind, TopNPhase, TopNReduction};

    let mut topn_count = 0;
    for fragment in owner.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::TopN {
                reduction, phase, ..
            } = &node.kind
            {
                topn_count += 1;
                assert!(matches!(reduction, TopNReduction::Rows));
                if matches!(phase, TopNPhase::Partial) {
                    let input = &fragment.nodes()[&node.inputs[0]];
                    assert!(
                        matches!(
                            input.kind,
                            NodeKind::Aggregate {
                                grouping: AggregateGrouping::Complete,
                                ..
                            }
                        ),
                        "an original row budget must read complete groups"
                    );
                }
            }
        }
    }
    assert!(
        topn_count > 0,
        "the original completed graph must retain its TopN"
    );
}

fn assert_grouped_state_topn_sources(owner: &super::super::SqlAuthoredPhysicalPlan) {
    use novarocks_physical_plan::{
        AggregateGrouping, AggregatePhase, PhysicalCallSite, TopNReduction,
    };
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let control = SqlCompileControl::unbounded();
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let mut reductions = 0;
    for fragment in owner.plan().fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::TopN {
                reduction:
                    TopNReduction::GroupedStates {
                        group_by, calls, ..
                    },
                ..
            } = &node.kind
            else {
                continue;
            };
            reductions += 1;
            let producer = &fragment.nodes()[&node.inputs[0]];
            let NodeKind::Aggregate {
                group_by: original_keys,
                calls: originals,
                grouping: AggregateGrouping::Partial,
                ..
            } = &producer.kind
            else {
                panic!("expected actual direct partial aggregate");
            };
            assert_eq!(
                group_by.iter().map(|(_, value)| value).collect::<Vec<_>>(),
                original_keys
                    .iter()
                    .map(|(_, value)| value)
                    .collect::<Vec<_>>()
            );
            assert_eq!(calls.len(), originals.len());
            for (ordinal, (call, original)) in calls.iter().zip(originals).enumerate() {
                let AggregatePhase::Intermediate = call.binding.phase else {
                    panic!("expected intermediate state reduction");
                };
                assert_eq!(original.binding.phase, AggregatePhase::Partial);
                assert_ne!(call.id, original.id);
                assert_ne!(call.output, original.output);
                let mut binding = original.binding.clone();
                binding.phase = call.binding.phase;
                assert_eq!(call.binding, binding);
                assert!(
                    fragment
                        .root_expression(node.id, call.arguments[0])
                        .unwrap()
                        .kind
                        .input_value()
                        == Some(original.output)
                );
                let ordinal = u32::try_from(ordinal).unwrap();
                let consumer = owner
                    .checked_aggregate_source_observed(
                        fragment,
                        node,
                        PhysicalCallSite::TopNState {
                            node: node.id,
                            call: ordinal,
                        },
                        call,
                        &mut work,
                    )
                    .unwrap();
                let source = owner
                    .checked_aggregate_source_observed(
                        fragment,
                        producer,
                        PhysicalCallSite::Aggregate {
                            node: producer.id,
                            call: ordinal,
                        },
                        original,
                        &mut work,
                    )
                    .unwrap();
                assert!(std::ptr::eq(consumer.captured(), source.captured()));
                let input = consumer.state_inputs_observed(&mut work).unwrap();
                assert_eq!(input.root().node, producer.id);
                assert_eq!(input.root().value, original.output);
            }
        }
    }
    assert!(
        reductions > 0,
        "actual completion must author a state reduction"
    );
    work.finish().unwrap();
}

#[test]
fn grouped_state_topn_stages_respects_user_disable_for_compiled() {
    {
        let completed = grouped_state_topn_stages_fixture_with_disabled(
            "SELECT c1,c2,c3,COUNT(*) AS cnt FROM all_t0 GROUP BY c1,c2,c3 ORDER BY c1,c2,c3 LIMIT 100",true,
        ).unwrap().into_complete().expect("all facts are supplied");
        assert_complete_group_topn_sources(&completed.into_plan());
    }
}

#[test]
fn grouped_state_topn_stages_candidate() {
    assert_grouped_state_topn_stages();
}

#[test]
fn grouped_state_topn_stages_multiple_aggregate_sources() {
    let sql = "SELECT c1,c2,c3,COUNT(*) AS cnt,SUM(c4) AS total,MIN(c4) AS lo,MAX(c4) AS hi FROM all_t0 GROUP BY c1,c2,c3 ORDER BY c1,c2,c3 LIMIT 100";
    let SqlCompileProgress::Complete(completed) = grouped_state_topn_stages_fixture(sql).unwrap()
    else {
        panic!("expected complete multi-aggregate state reduction");
    };
    let owner = completed.into_plan();
    assert!(owner.plan().fragments().values().any(|fragment| {
        fragment.nodes().values().any(|node| {
            matches!(
                &node.kind,
                NodeKind::TopN {
                    reduction: novarocks_physical_plan::TopNReduction::GroupedStates { calls, .. },
                    ..
                } if calls.len() == 4
            )
        })
    }));
    assert_grouped_state_topn_sources(&owner);
}

fn assert_distinct_rows_topn_stages() {
    let mut failures = Vec::new();
    for (sql, offset) in [
        (
            "select distinct c2,c1 from all_numbers_t0 where c2 = 7 order by 1,2 limit 1",
            0,
        ),
        (
            "select distinct c2,c1 from all_numbers_t0 where c2 = 7 order by 1,2 OFFSET 30 LIMIT 1",
            30,
        ),
    ] {
        for estimates in [false, true] {
            match distinct_rows_topn_stages_fixture(sql, estimates) {
                Ok(SqlCompileProgress::Complete(completed)) => {
                    let plan = completed.plan();
                    let result = plan.result_port().expect("result port");
                    let fields = result
                        .fields
                        .iter()
                        .map(|field| (field.name.as_ref(), field.ty.clone()))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        fields,
                        vec![
                            ("c2", ValueType::new(DataType::Int16, true)),
                            ("c1", ValueType::new(DataType::Int8, true)),
                        ],
                    );
                    assert!(plan.fragments().values().all(|fragment| {
                        fragment.dop_domain().min == 2 && fragment.dop_domain().max == 2
                    }));
                    let fragment = &plan.fragments()[&result.fragment];
                    let root = &fragment.nodes()[&fragment.root()];
                    assert_eq!(
                        root.kind,
                        NodeKind::Limit {
                            phase: novarocks_physical_plan::LimitPhase::OrderedFinal,
                            limit: Some(1),
                            offset,
                        }
                    );
                    let NodeKind::ExchangeSource { edge, .. } =
                        fragment.nodes()[&root.inputs[0]].kind
                    else {
                        panic!("expected ordered gather");
                    };
                    let gather = &plan.edges()[&edge];
                    assert_eq!(gather.merge_keys.as_ref().unwrap().source.len(), 2);
                    let producer = &plan.fragments()[&gather.source.fragment];
                    let merge = &producer.nodes()[&producer.root()];
                    assert!(matches!(
                        merge.kind,
                        NodeKind::LocalExchange(
                            novarocks_physical_plan::LocalExchange::MergeLanes { .. }
                        )
                    ));
                    assert!(matches!(
                        producer.nodes()[&merge.inputs[0]].kind,
                        NodeKind::TopN {
                            phase: novarocks_physical_plan::TopNPhase::Partial,
                            reduction: novarocks_physical_plan::TopNReduction::Rows,
                            limit,
                            offset: 0,
                            ..
                        } if limit == offset + 1
                    ));
                }
                Ok(SqlCompileProgress::Incomplete(_)) => {
                    failures.push(format!("unexpected incomplete plan for {sql}"));
                }
                Err(error) => {
                    failures.push(error.to_string());
                }
            }
        }
    }
    assert!(failures.is_empty(), "compiled: {failures:?}");
}

#[test]
fn distinct_rows_topn_stages_candidate() {
    assert_distinct_rows_topn_stages();
}

/// The frozen `Estimates` text of the nodes a test selects.
pub(super) fn node_estimates(
    plan: &novarocks_physical_plan::PhysicalPlan,
    select: impl Fn(&NodeKind) -> bool,
) -> Vec<&str> {
    use novarocks_physical_plan::AnnotationSubject::Node;
    plan.annotations()
        .iter()
        .filter(|annotation| annotation.key.as_ref() == "optimizer.estimates")
        .filter(|annotation| {
            matches!(annotation.subject, Node(fragment, node)
                if select(&plan.fragments()[&fragment].nodes()[&node].kind))
        })
        .map(|annotation| annotation.value.as_ref())
        .collect()
}

fn scan_estimates(plan: &novarocks_physical_plan::PhysicalPlan) -> Vec<&str> {
    node_estimates(plan, |kind| matches!(kind, NodeKind::Scan { .. }))
}

fn broadcast_estimates(plan: &novarocks_physical_plan::PhysicalPlan) -> Vec<&str> {
    node_estimates(plan, |kind| {
        matches!(kind, NodeKind::ExchangeSource { edge, .. }
            if plan.edges()[edge].partitioning.destination
                == novarocks_physical_plan::Distribution::Broadcast)
    })
}

fn temporal_columns() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
    use novarocks_catalog_types::schema::{ColumnDef, SqlType};
    use novarocks_scalar_types::{TemporalPrecision, TemporalType};
    let temporal = |name: &str, t: TemporalType| ColumnDef {
        name: name.into(),
        data_type: t.carrier(),
        logical_type: Some(SqlType::Temporal(t)),
        nullable: true,
        write_default: None,
    };
    vec![
        ColumnDef {
            name: "k".into(),
            data_type: DataType::Int64,
            logical_type: None,
            nullable: true,
            write_default: None,
        },
        ColumnDef {
            name: "d".into(),
            data_type: DataType::Date32,
            logical_type: Some(SqlType::Date),
            nullable: true,
            write_default: None,
        },
        temporal(
            "ts",
            TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
        ),
        temporal(
            "tz",
            TemporalType::TimestampWithTimeZone(TemporalPrecision::MICROSECONDS),
        ),
    ]
}
fn expected_read_metrics() -> Vec<StatisticsMetric> {
    use StatisticsMetric::*;
    let mut metrics = vec![RowCount];
    for name in ["k", "d", "ts", "tz"] {
        metrics.extend([
            NullCount {
                column: name.into(),
            },
            Minimum {
                column: name.into(),
            },
            Maximum {
                column: name.into(),
            },
            AverageSize {
                column: name.into(),
            },
            ThetaNdv {
                column: name.into(),
            },
        ]);
    }
    metrics
}

#[test]
fn query_and_explain_read_temporal_bounds_before_optimization() {
    for intent in [
        SqlCompileIntent::Query,
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Verbose,
            analyze: false,
        },
    ] {
        let control = SqlCompileControl::unbounded();
        let ordinary = matches!(intent, SqlCompileIntent::Query);
        let seed = request(
            installed![Identity],
            "SELECT k, d, ts, tz FROM orders",
            intent,
        )
        .try_into_completion()
        .unwrap();
        let catalog = incomplete(SqlCompiler::start(seed, &control).unwrap());
        let facts = catalog_facts_with(&catalog, |need| {
            resolved_with_columns(need, temporal_columns())
        });
        let stats = incomplete(SqlCompiler::finish(catalog, facts, &control).unwrap());
        if ordinary {
            assert!(matches!(stats.needs(), SqlNeedBatch::ConnectorReads(_)));
            continue;
        }
        let SqlNeedBatch::Statistics(needs) = stats.needs() else {
            panic!("Expected table statistics")
        };
        assert_eq!(needs.len(), 1);
        assert_eq!(needs[0].metrics(), expected_read_metrics().as_slice());
    }
}
#[test]
fn select_and_explain_estimate_scans_from_the_supplied_row_count() {
    for rows in [7, 13] {
        let query = complete_with_exact_statistics(
            installed![Identity],
            "select order_key from orders",
            SqlCompileIntent::Query,
            rows,
        );
        let explain = complete_with_exact_statistics(
            installed![Identity],
            "select order_key from orders",
            SqlCompileIntent::Explain {
                level: crate::explain::ExplainLevel::Verbose,
                analyze: false,
            },
            rows,
        );
        let bytes = rows * 9;
        let expected =
            format!("{{rows: {rows} ({bytes}B), cpu: {bytes}, memory: 0B, network: 0B}}");
        assert_eq!(
            scan_estimates(query.plan()),
            ["{rows: ? (?), cpu: ?, memory: 0B, network: 0B}"]
        );
        assert_eq!(scan_estimates(explain.plan()), [expected.as_str()]);
    }
}

#[test]
fn self_join_estimates_each_scan_and_keeps_relation_aliases() {
    let completed = complete_with_exact_statistics(
        installed![Value],
        "select lhs.order_key from orders lhs join orders rhs on lhs.order_key = rhs.order_key",
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Verbose,
            analyze: false,
        },
        17,
    );
    assert_eq!(
        scan_estimates(completed.plan()),
        ["{rows: 17 (153B), cpu: 153, memory: 0B, network: 0B}"; 2]
    );
    let names = completed
        .plan()
        .annotations()
        .iter()
        .filter(|annotation| annotation.key.as_ref() == "sql.display_name")
        .map(|annotation| annotation.value.as_ref())
        .collect::<Vec<_>>();
    assert!(names.contains(&"lhs.order_key"));
    assert!(names.contains(&"rhs.order_key"));
}

#[test]
fn a_missing_row_count_is_never_fabricated() {
    let catalog = incomplete(
        SqlCompiler::start(
            request(
                installed![Identity],
                "select order_key from orders",
                SqlCompileIntent::Explain {
                    level: crate::explain::ExplainLevel::Verbose,
                    analyze: false,
                },
            )
            .try_into_completion()
            .expect("seed"),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("catalog"),
    );
    let statistics = incomplete(answer_catalog(catalog));
    let connector = incomplete(answer_statistics(statistics));
    let completed = answer_connector(connector)
        .into_complete()
        .expect("completed");
    assert_eq!(
        scan_estimates(completed.plan()),
        ["{rows: ? (?), cpu: ?, memory: 0B, network: 0B}"]
    );
}

#[test]
fn a_broadcast_is_sized_by_its_fixed_carrier_not_by_file_widths() {
    for supplied_width in [None, Some(20.25), Some(42.5)] {
        let compile_request = request(
            installed![Value],
            "select lhs.order_key from orders lhs join orders rhs on lhs.order_key = rhs.order_key",
            SqlCompileIntent::Explain {
                level: crate::explain::ExplainLevel::Verbose,
                analyze: false,
            },
        );
        let catalog = incomplete(
            SqlCompiler::start(
                compile_request.try_into_completion().expect("seed"),
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("catalog"),
        );
        let statistics = incomplete(answer_catalog(catalog));
        let connector = incomplete(answer_frozen_statistics(
            statistics,
            available_statistics_evidence_with_average_size(10, supplied_width),
        ));
        // The owned continuation is the only remaining statistics holder.
        // No catalog object or mutable external evidence exists at finish.
        let completed = answer_connector(connector)
            .into_complete()
            .expect("complete");
        // Each BIGINT has eight payload bytes and one null flag, and three
        // workers receive a copy.
        assert_eq!(
            broadcast_estimates(completed.plan()),
            ["{rows: 10 (90B), cpu: 16M, memory: 5B, network: 270B}"]
        );
    }
}

#[test]
fn source_free_ctes_do_not_fabricate_base_statistics_or_known_zero_rows() {
    let scenarios = [
        (
            "WITH big_probe AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 1000000))), no_stats AS (SELECT k FROM (SELECT sequential_number + 0 AS k FROM TABLE(sequence(1, 100000000))) projected WHERE k > 0) SELECT COUNT(*) AS cnt FROM big_probe p JOIN no_stats b ON p.k = b.k",
            false,
        ),
        (
            "WITH p AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 1000))), b AS (SELECT sequential_number AS k FROM TABLE(sequence(1, 10))) SELECT COUNT(*) AS cnt FROM p JOIN b ON p.k = b.k",
            true,
        ),
    ];
    for (sql, small_build) in scenarios {
        let mut compile_request = request(
            installed![Numeric, Value, Aggregate],
            sql,
            SqlCompileIntent::Explain {
                level: crate::explain::ExplainLevel::Verbose,
                analyze: false,
            },
        );
        // Match the SQL fixtures' fixed probe/build roles. Otherwise join
        // commutativity may legally broadcast the smaller probe relation.
        compile_request.session.optimizer_settings.disabled_rules =
            vec!["JoinCommutativity".to_string()];
        let completed = SqlCompiler::start(
            compile_request.try_into_completion().expect("seed"),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("source-free compilation")
        .into_complete()
        .expect("no catalog/statistics/connector needs");
        let text = crate::explain::completed_tree::render_completed_plan_tree(
            completed.plan(),
            crate::explain::ExplainLevel::Verbose,
            &SqlCompileControl::unbounded(),
        )
        .expect("completed costs");
        if small_build {
            assert_eq!(
                broadcast_estimates(completed.plan()),
                ["{rows: 10 (90B), cpu: 16M, memory: 5B, network: 270B}"]
            );
            assert!(
                text.iter()
                    .any(|line| line.contains("HASH JOIN (BROADCAST, INNER"))
            );
        } else {
            // These expressions have no external base-row observation.
            // Generated cardinalities remain positive derived facts: the
            // absence of a QueryStatsSnapshot is not a known-zero table.
            assert!(
                text.iter()
                    .any(|line| line.contains("HASH JOIN (PARTITIONED, INNER"))
            );
            assert!(
                !text
                    .iter()
                    .any(|line| line.contains("HASH JOIN (BROADCAST"))
            );
            assert!(
                text.iter()
                    .any(|line| line.contains("GENERATE_SERIES(1, 100000000, 1)"))
            );
            assert!(
                node_estimates(completed.plan(), |kind| {
                    matches!(kind, NodeKind::GenerateSeries { .. })
                })
                .iter()
                .any(|text| text.starts_with("{rows: 100000000 ("))
            );
        }
    }
}

#[test]
fn access_to_an_unused_field_precedes_mv_discovery_and_statistics() {
    let request = request_with_mv(
        installed![Identity],
        "SELECT 1 FROM (SELECT order_key FROM orders) t",
        SqlCompileIntent::Query,
        true,
    )
    .require_relation_access();
    let control = SqlCompileControl::unbounded();
    let catalog =
        incomplete(SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap());
    let access = incomplete(answer_catalog(catalog));
    let SqlNeedBatch::RelationAccess { id, relations } = access.needs() else {
        panic!("original reads must precede optional planning work");
    };
    assert_eq!(relations.len(), 1);
    let read = &relations[0];
    assert_eq!(read.relation().unwrap().relation.table, "orders");
    assert_eq!(
        read.relation().unwrap().columns,
        ["order_key".to_owned()].into()
    );
    let denied = SqlCompileError::access(
        novarocks_access_control::AccessError::Denied("Cannot select order_key".into()),
        read.span,
    );
    let SqlCompileError::Analyze(error) = denied else {
        panic!("expected permission denial")
    };
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::PermissionDenied
    );
    assert_eq!(error.span(), Some(read.span));
    let allowed = SqlFactBatch::RelationAccess(*id);
    let next = incomplete(SqlCompiler::finish(access, allowed, &control).unwrap());
    assert!(matches!(next.needs(), SqlNeedBatch::MaterializedViews(_)));
}

#[test]
fn same_value_view_fields_survive_access_and_physical_completion() {
    let control = SqlCompileControl::unbounded();
    let initial = request_with_mv(
        installed![Identity],
        "SELECT b, a FROM v",
        SqlCompileIntent::Query,
        false,
    )
    .require_relation_access()
    .try_into_completion()
    .unwrap();
    let catalog = incomplete(SqlCompiler::start(initial, &control).unwrap());
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        panic!("view lookup")
    };
    let need = &needs[0];
    let mut view = crate::testkit::completion::view_definition(
        need,
        "SELECT order_key AS a, order_key AS b FROM orders",
    );
    let mut a = view.columns[0].clone();
    a.name = "a".into();
    let mut b = a.clone();
    b.name = "b".into();
    Arc::make_mut(&mut view).columns = vec![a, b].into();
    let fact = CatalogRelationFact::view(need, view).unwrap();
    let base = incomplete(
        SqlCompiler::finish(
            catalog,
            SqlFactBatch::CatalogRelations(vec![fact].into()),
            &control,
        )
        .unwrap(),
    );
    let access = incomplete(answer_catalog(base));
    let SqlNeedBatch::RelationAccess { id, relations } = access.needs() else {
        panic!("invoker reads")
    };
    assert_eq!(relations.len(), 2);
    assert_eq!(
        relations[0].relation().unwrap().columns,
        ["a", "b"].map(String::from).into()
    );
    assert_eq!(
        relations[1].relation().unwrap().columns,
        ["order_key".to_owned()].into()
    );
    let allowed = SqlFactBatch::RelationAccess(*id);
    let reads = incomplete(SqlCompiler::finish(access, allowed, &control).unwrap());
    let SqlNeedBatch::ConnectorReads(needs) = reads.needs() else {
        panic!("connector reads")
    };
    assert_eq!(needs.len(), 1);
    assert_eq!(needs[0].columns().len(), 1);
    let SqlCompileProgress::Complete(completed) = answer_connector(reads) else {
        panic!("physical plan")
    };
    let output = completed.plan().result_port().unwrap();
    assert_eq!(
        output
            .fields
            .iter()
            .map(|f| f.alias.as_deref().unwrap_or(f.name.as_ref()))
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
}

#[test]
fn io_stops_before_fragmentation_with_or_without_negotiated_scans() {
    use crate::compiler::SqlPlanningProgress;
    let control = SqlCompileControl::unbounded();
    for (sql, expected) in [
        ("SELECT 1", 0),
        ("SELECT order_key FROM orders", 1),
        ("SELECT order_key FROM orders WHERE order_key >= 100", 1),
    ] {
        let seed = request_with_mv(
            installed![Identity, Value],
            sql,
            SqlCompileIntent::Query,
            false,
        )
        .require_relation_access()
        .try_into_completion()
        .unwrap();
        let mut current = incomplete(SqlCompiler::start(seed, &control).unwrap());
        let mut statistics = 0;
        let mut scans = 0;
        loop {
            let facts = match current.needs() {
                SqlNeedBatch::CatalogRelations(_) => catalog_facts(&current),
                SqlNeedBatch::RelationAccess { id, .. } => {
                    let fact = SqlFactBatch::RelationAccess(*id);
                    current = current.for_io().unwrap();
                    fact
                }
                SqlNeedBatch::Statistics(needs) => {
                    statistics += needs.len();
                    SqlFactBatch::Statistics(
                        needs
                            .iter()
                            .map(|n| frozen_statistics_fact(n, available_statistics_evidence(12)))
                            .collect(),
                    )
                }
                SqlNeedBatch::ConnectorReads(needs) => {
                    scans += needs.len();
                    SqlFactBatch::ConnectorReads(
                        needs
                            .iter()
                            .map(|n| {
                                ConnectorReadFact::negotiated(n, connector_contract(n)).unwrap()
                            })
                            .collect(),
                    )
                }
                other => panic!("unexpected IO need {other:?}"),
            };
            match SqlCompiler::finish_planning(current, facts, &control).unwrap() {
                SqlPlanningProgress::Step(step) => current = incomplete(step),
                SqlPlanningProgress::Io(io) => {
                    assert_eq!((statistics, scans), (expected, expected), "{sql}");
                    let doc: serde_json::Value =
                        serde_json::from_str(&io.encode(&control).unwrap()).unwrap();
                    let inputs = doc["inputTableColumnInfos"].as_array().unwrap();
                    assert_eq!(inputs.len(), expected);
                    if sql.contains("WHERE") {
                        assert_eq!(
                            inputs[0]["constraint"]["columnConstraints"][0]["domain"]["ranges"][0]
                                ["low"]["value"],
                            "100"
                        );
                    }
                    break;
                }
            }
        }
    }
}

fn distributed_fixture(sql: &str, rows: Option<u64>) -> super::super::SqlCompletedPlan {
    let control = SqlCompileControl::unbounded();
    let seed = request_with_mv(
        installed![Identity, Value, Aggregate, Numeric],
        sql,
        SqlCompileIntent::Explain {
            level: crate::compiler::ExplainLevel::Normal,
            analyze: false,
        },
        false,
    )
    .require_relation_access()
    .try_into_completion()
    .unwrap();
    let mut progress = SqlCompiler::start(seed, &control).unwrap();
    loop {
        let mut current = match progress {
            SqlCompileProgress::Complete(plan) => return plan,
            SqlCompileProgress::Incomplete(c) => c,
        };
        let facts = match current.needs() {
            SqlNeedBatch::CatalogRelations(_) => catalog_facts(&current),
            SqlNeedBatch::RelationAccess { id, .. } => {
                let fact = SqlFactBatch::RelationAccess(*id);
                current = current.for_distributed_json().unwrap();
                fact
            }
            SqlNeedBatch::Statistics(needs) => {
                if let Some(rows) = rows {
                    SqlFactBatch::Statistics(
                        needs
                            .iter()
                            .map(|need| {
                                frozen_statistics_fact(need, available_statistics_evidence(rows))
                            })
                            .collect(),
                    )
                } else {
                    progress = answer_statistics(current);
                    continue;
                }
            }
            SqlNeedBatch::ConnectorReads(_) => {
                progress = answer_connector(current);
                continue;
            }
            other => panic!("unexpected distributed need {other:?}"),
        };
        progress = SqlCompiler::finish(current, facts, &control).unwrap();
    }
}

#[test]
fn distributed_json_preserves_each_fragment_root_children_and_exchange() {
    use crate::compiler::{DisplaySource, DistributedJson, SqlExplainNodeKey};
    use serde_json::Value;
    let control = SqlCompileControl::unbounded();
    let mut saw_exchange = false;
    let mut saw_merge = false;
    for sql in [
        "SELECT 1 AS a, 1 AS a",
        "SELECT count(order_key) FROM orders WHERE order_key >= 100",
        "SELECT order_key FROM orders ORDER BY order_key DESC NULLS FIRST",
        "SELECT order_key FROM orders ORDER BY order_key LIMIT 1",
        "SELECT order_key FROM orders UNION ALL SELECT order_key FROM orders",
    ] {
        let completed = distributed_fixture(sql, Some(12));
        let plan = completed.plan();
        let json = DistributedJson::new(plan, completed.display_annotations(), &control).unwrap();
        let doc: Value = serde_json::from_str(&json.encode().unwrap()).unwrap();
        assert_eq!(doc.as_object().unwrap().len(), plan.fragments().len());
        for (&id, fragment) in plan.fragments() {
            let tree = &doc[json.index().numbers()[id].to_string()];
            assert_eq!(
                *tree,
                serde_json::from_str::<Value>(&json.fragment(id).unwrap()).unwrap()
            );
            assert_eq!(tree["id"].as_str(), json.index().root(id));
            let root = if let Some(port) = plan.result_port().filter(|port| port.fragment == id) {
                assert_eq!(tree["name"], "Output");
                assert_eq!(tree["outputs"].as_array().unwrap().len(), port.fields.len());
                assert_eq!(tree["estimates"], serde_json::json!([]));
                assert_eq!(tree["children"].as_array().unwrap().len(), 1);
                &tree["children"][0]
            } else {
                tree
            };
            let mut pending = vec![(fragment.root(), root)];
            while let Some((local, rendered)) = pending.pop() {
                let node = &fragment.nodes()[&local];
                let key = SqlExplainNodeKey::new(id, local);
                let name = rendered["id"].as_str().unwrap();
                assert_eq!(json.index().source(name), Some(DisplaySource::Real(key)));
                assert_eq!(json.index().real(key), Some(name));
                let children = rendered["children"].as_array().unwrap();
                assert_eq!(children.len(), node.inputs.len());
                pending.extend(node.inputs.iter().copied().zip(children));
                if let NodeKind::ExchangeSource { edge, .. } = &node.kind {
                    let exchange = &plan.edges()[edge];
                    let source = exchange.source.fragment;
                    if exchange.merge_keys.is_some() {
                        saw_merge = true;
                        assert_eq!(rendered["name"], "RemoteMerge");
                    } else {
                        saw_exchange = true;
                        assert_eq!(rendered["name"], "RemoteSource");
                    }
                    assert_eq!(
                        rendered["descriptor"]["sourceFragmentIds"],
                        format!("[{}]", json.index().numbers()[source])
                    );
                }
            }
        }
    }
    assert!(saw_exchange && saw_merge);
}

#[test]
fn distributed_json_reports_measured_empty_one_and_unknown_scan_rows() {
    use crate::compiler::DistributedJson;
    use serde_json::Value;
    let control = SqlCompileControl::unbounded();
    for rows in [Some(0), Some(1), None] {
        let completed = distributed_fixture("SELECT order_key FROM orders", rows);
        let json =
            DistributedJson::new(completed.plan(), completed.display_annotations(), &control)
                .unwrap();
        let doc: Value = serde_json::from_str(&json.encode().unwrap()).unwrap();
        let mut pending: Vec<_> = doc.as_object().unwrap().values().collect();
        let mut scans = 0;
        while let Some(node) = pending.pop() {
            pending.extend(node["children"].as_array().unwrap());
            if node["name"] == "TableScan" {
                scans += 1;
                let estimate = &node["estimates"];
                if let Some(rows) = rows {
                    assert_eq!(
                        estimate[0]["outputRowCount"].as_f64(),
                        Some(rows as f64),
                        "{node}"
                    );
                } else {
                    assert!(
                        estimate == &serde_json::json!([])
                            || estimate[0]["outputRowCount"] == "NaN",
                        "{node}"
                    );
                }
            }
        }
        assert_eq!(scans, 1, "{doc}");
    }
}

#[test]
fn distributed_estimates_keep_unknown_dimensions_and_ignore_reorder_costs() {
    use crate::{
        compiler::SqlExplainNodeKey, explain::distributed_json::facts::Facts,
        planner::physical::PlannerCostEstimate,
    };
    use novarocks_physical_plan::{FragmentId, NodeId};
    let mut stats = connector_type_scan(ValueType::new(DataType::Int64, false), 1).stats;
    stats.rows_known = false;
    let mut facts = Facts::default();
    let key = SqlExplainNodeKey::new(FragmentId::new(0), NodeId::new(3));
    let mut local = PlannerCostEstimate {
        cpu_cost: 0.,
        memory_cost: 77.,
        network_cost: 13.,
        known: crate::optimizer::statistics::KnownCosts {
            cpu: false,
            memory: false,
            network: false,
        },
    };
    stats.reorder_cost = Some(local.clone());
    facts.estimate(key, &stats, Some(&local), false).unwrap();
    assert!(facts.estimates.is_empty());
    local.known.cpu = true;
    local.known.network = true;
    facts.estimate(key, &stats, Some(&local), false).unwrap();
    assert_eq!(
        facts.estimates[&key],
        serde_json::json!({"cpuCost":0.0,"memoryCost":"NaN","networkCost":13.0,"outputRowCount":"NaN","outputSizeInBytes":"NaN"})
    );
}

/// Complete an executing statement over `orders`, whose rows are filtered by
/// `filter` when one is given.
fn executed_fixture(sql: &str, filter: Option<&str>) -> super::super::SqlAuthoredPhysicalPlan {
    use crate::compiler::{RelationPolicyFacts, SelectedPolicy};
    let control = SqlCompileControl::unbounded();
    let seed = request_with_mv(
        installed![Identity, Value, Aggregate, Numeric],
        sql,
        SqlCompileIntent::Query,
        false,
    )
    .require_relation_access()
    .try_into_completion()
    .unwrap();
    let mut progress = SqlCompiler::start(seed, &control).unwrap();
    loop {
        let current = match progress {
            SqlCompileProgress::Complete(plan) => return plan.into_plan(),
            SqlCompileProgress::Incomplete(current) => current,
        };
        let facts = match current.needs() {
            SqlNeedBatch::CatalogRelations(needs) => SqlFactBatch::CatalogRelations(
                needs
                    .iter()
                    .map(|need| {
                        if need.policy_request().is_some() {
                            let selected = filter.map(|sql| SelectedPolicy {
                                sql: sql.into(),
                                subject: None,
                            });
                            return CatalogRelationFact::policies(
                                need,
                                RelationPolicyFacts {
                                    filters: selected.into_iter().collect(),
                                    ..Default::default()
                                },
                            );
                        }
                        let mut fact =
                            CatalogRelationFact::resolved(need, resolved_table(need)).unwrap();
                        fact.request_read_policies(
                            novarocks_access_control::AccessSubject::new("reader", vec![]).unwrap(),
                        );
                        fact
                    })
                    .collect(),
            ),
            SqlNeedBatch::RelationAccess { id, .. } => SqlFactBatch::RelationAccess(*id),
            SqlNeedBatch::Statistics(_) => {
                progress = answer_statistics(current);
                continue;
            }
            SqlNeedBatch::ConnectorReads(_) => {
                progress = answer_connector(current);
                continue;
            }
            other => panic!("unexpected need {other:?}"),
        };
        progress = SqlCompiler::finish(current, facts, &control).unwrap();
    }
}

/// The graph alone: ids, names, edges, scanned tables and estimates.
fn assert_structure_only(display: &crate::compiler::PlanDisplay, stage_base: u32) {
    for fragment in display.fragments() {
        for node in fragment.nodes() {
            assert!(node.structure_only, "{node:?}");
        }
        let rendered = fragment.render(stage_base).unwrap();
        assert!(
            !rendered.contains("order_key") && !rendered.contains("424242"),
            "{rendered}"
        );
        let tree: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(tree["id"], *fragment.root().id);
        let mut pending = vec![(fragment.root(), &tree)];
        while let Some((node, json)) = pending.pop() {
            assert_eq!(json["name"], node.name);
            assert_eq!(json["outputs"], serde_json::json!([]));
            assert_eq!(json["details"], serde_json::json!([]));
            let mut expected = serde_json::Map::new();
            if let Some(table) = &node.table {
                expected.insert("table".into(), table.as_str().into());
            }
            if let [source] = node.remote_sources.as_slice() {
                let ids = format!("[{}]", source + stage_base);
                expected.insert("sourceFragmentIds".into(), ids.into());
            }
            assert_eq!(json["descriptor"], serde_json::Value::Object(expected));
            let children = json["children"].as_array().unwrap();
            assert_eq!(children.len(), node.children.len());
            pending.extend(
                node.children
                    .iter()
                    .map(|child| fragment.child(child))
                    .zip(children),
            );
        }
    }
}

#[test]
fn an_executed_plan_is_described_like_explain_once_its_names_are_visible() {
    let sql = "SELECT count(order_key) FROM orders WHERE order_key >= 424242";
    let explained = distributed_fixture(sql, None);
    let control = SqlCompileControl::unbounded();
    let json = crate::compiler::DistributedJson::new(
        explained.plan(),
        explained.display_annotations(),
        &control,
    )
    .unwrap();

    let owner = executed_fixture(sql, None);
    let draft = owner.display().unwrap();
    let columns: Vec<_> = draft
        .names()
        .unwrap()
        .0
        .values()
        .flat_map(|tables| tables.values().flatten())
        .collect();
    assert_eq!(columns, ["order_key"]);
    let unchecked = draft.publish();
    assert_structure_only(&unchecked, 0);

    draft.allow();
    let display = draft.publish();
    assert!(display.retained_bytes() > unchecked.retained_bytes());
    let mut remote = 0;
    for fragment in display.fragments() {
        let text = fragment.render(0).unwrap();
        assert_eq!(text, json.fragment(fragment.id()).unwrap());
        // A later execution of the statement moves every reference.
        let moved = fragment.render(3).unwrap();
        for source in fragment.nodes().iter().flat_map(|n| &n.remote_sources) {
            remote += 1;
            assert!(moved.contains(&format!("\"sourceFragmentIds\":\"[{}]\"", source + 3)));
        }
    }
    assert!(remote > 0);
    let text: String = display
        .fragments()
        .map(|fragment| fragment.render(0).unwrap())
        .collect();
    assert!(text.contains("424242"), "{text}");
    // EXPLAIN keeps its own facts and does not execute.
    assert!(explained.into_plan().display().is_none());
}

#[test]
fn a_row_filter_leaves_the_graph_table_and_estimates_but_no_expression() {
    let owner = executed_fixture(
        "SELECT count(order_key) FROM orders",
        Some("order_key > 424242"),
    );
    let draft = owner.display().unwrap();
    assert!(draft.names().is_none());
    // A visible name does not make the literal of the policy public.
    draft.allow();
    let display = draft.publish();
    assert_structure_only(&display, 3);
    let scans: Vec<_> = display
        .fragments()
        .flat_map(|fragment| fragment.nodes())
        .filter_map(|node| node.table.as_deref())
        .collect();
    assert_eq!(scans.len(), 1);
    assert!(scans[0].ends_with(".orders"), "{scans:?}");
}

#[test]
fn a_scan_without_public_columns_still_shows_its_public_table() {
    use crate::{
        compiler::SqlExplainNodeKey,
        explain::distributed_json::facts::Facts,
        planner::{physical::PhysicalPlanKind, table::SqlMvViewProjection},
    };
    use novarocks_physical_plan::{FragmentId, NodeId, ValueId};
    let mut plan = connector_type_scan(ValueType::new(DataType::Int64, false), 2);
    let PhysicalPlanKind::Scan(scan) = &mut plan.kind else {
        unreachable!()
    };
    let ScanSource::Sql(source) = &mut scan.table.source;
    source.display_mv = Some(std::sync::Arc::new(SqlMvViewProjection {
        identity: SqlTableIdentity {
            catalog: "iceberg".into(),
            namespace: "sales".into(),
            table: "daily".into(),
        },
        // c1 is a stored helper without a public name.
        storage_ordinals: Box::new([0]),
        public_names: Box::new(["day".into()]),
    }));
    let key = SqlExplainNodeKey::new(FragmentId::new(0), NodeId::new(3));
    let mut facts = Facts::default();
    let refused = facts.record(
        key,
        &plan,
        &[ValueId::new(0), ValueId::new(1)],
        &SqlCompileControl::unbounded(),
    );
    assert!(refused.is_err());
    assert_eq!(facts.tables[&key], "iceberg.sales.daily");
    assert!(facts.columns.is_empty());
}

#[test]
fn inputs_carry_the_role_their_node_gives_them() {
    use crate::compiler::{DisplayNodeKind, PlanDisplay};
    let fields = |display: &PlanDisplay, kind: DisplayNodeKind| {
        display
            .fragments()
            .flat_map(|fragment| fragment.nodes())
            .find(|node| node.kind == kind)
            .map(|node| {
                let mut fields: Vec<_> = node
                    .children
                    .iter()
                    .map(|child| child.role.field().unwrap())
                    .collect();
                fields.sort_unstable();
                fields
            })
            .unwrap_or_else(|| panic!("no {kind:?} in {display:?}"))
    };
    for (sql, kind, expected) in [
        (
            "SELECT a.order_key FROM orders a JOIN orders b ON a.order_key = b.order_key",
            DisplayNodeKind::Join,
            ["left", "right"],
        ),
        (
            "SELECT order_key FROM orders WHERE order_key IN (SELECT order_key FROM orders)",
            DisplayNodeKind::SemiJoin,
            ["filteringSource", "source"],
        ),
        (
            "SELECT order_key FROM orders UNION ALL SELECT order_key FROM orders",
            DisplayNodeKind::Union,
            ["sources", "sources"],
        ),
    ] {
        let display = executed_fixture(sql, None).display().unwrap().publish();
        assert_eq!(fields(&display, kind), expected, "{sql}");
    }
}
