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
//! Which query orders reach the plan. An order below the statement root counts
//! only when its own query layer also limits or skips rows.
// Design: ADR-0470 (docs/adr/ADR-0470-skip-query-ordering-that-no-reader-observes.md)
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{NodeKind, PhysicalPlan};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{
    SessionOptimizerSettings, SqlAuthoredPhysicalPlan, SqlCompileError, SqlCompileProgressError,
};
use novarocks_sql_testkit::{fixture_optimizer_settings, try_sql_source_with_optimizer_in};

fn settings(skip_redundant_sort: Option<bool>) -> SessionOptimizerSettings {
    SessionOptimizerSettings {
        skip_redundant_sort,
        // One node then stands for each ordered row count.
        use_partial_topn: Some(false),
        ..fixture_optimizer_settings()
    }
}

fn try_compile(
    sql: &str,
    skip: Option<bool>,
) -> Result<SqlAuthoredPhysicalPlan, SqlCompileProgressError> {
    let mut fields = ["a", "b", "k"]
        .map(|name| Field::new(name, DataType::Int64, true))
        .to_vec();
    fields.push(Field::new(
        "m",
        DataType::Map(
            std::sync::Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Int32, false),
                        Field::new("value", DataType::Int64, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
        true,
    ));
    try_sql_source_with_optimizer_in(
        installed![Window, Aggregate, Numeric, Value, Conversion, System],
        sql,
        &fields,
        Default::default(),
        settings(skip),
    )
}

#[track_caller]
fn compile(sql: &str, skip: Option<bool>) -> SqlAuthoredPhysicalPlan {
    try_compile(sql, skip).unwrap_or_else(|error| panic!("{sql} {skip:?}: {error:?}"))
}

fn count(plan: &PhysicalPlan, matches: impl Fn(&NodeKind) -> bool) -> usize {
    plan.fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter(|node| matches(&node.kind))
        .count()
}

/// The nodes that order rows, with or without a row count.
fn orders(plan: &PhysicalPlan) -> usize {
    count(plan, |kind| {
        matches!(kind, NodeKind::Sort { .. } | NodeKind::TopN { .. })
    })
}

#[test]
fn only_an_order_that_a_reader_observes_reaches_the_plan() {
    for (sql, skipped, kept) in [
        ("SELECT a FROM fixture.source ORDER BY a", 1, 1),
        (
            "SELECT a FROM (SELECT a FROM fixture.source ORDER BY a) t",
            0,
            1,
        ),
        (
            "WITH t AS (SELECT a FROM fixture.source ORDER BY a) SELECT a FROM t",
            0,
            1,
        ),
        // Every layer answers for itself.
        (
            "SELECT a FROM (SELECT a, k FROM (SELECT a, b, k FROM fixture.source ORDER BY b) x
             ORDER BY k) y ORDER BY a",
            1,
            3,
        ),
        // A parenthesized query is a layer below the root.
        ("(SELECT a FROM fixture.source ORDER BY a)", 0, 1),
        ("(SELECT a FROM fixture.source ORDER BY a) LIMIT 2", 0, 1),
        (
            "(SELECT a FROM fixture.source ORDER BY a)
             UNION ALL (SELECT b FROM fixture.source ORDER BY b)",
            0,
            2,
        ),
        (
            "SELECT * FROM (SELECT a FROM fixture.source UNION ALL SELECT b FROM fixture.source
             ORDER BY 1) t",
            0,
            1,
        ),
        // A count above the layer selects from rows without a defined order.
        (
            "SELECT a FROM (SELECT a FROM fixture.source ORDER BY a) t LIMIT 2",
            0,
            1,
        ),
    ] {
        for (skip, expected) in [(None, skipped), (Some(true), skipped), (Some(false), kept)] {
            assert_eq!(
                orders(compile(sql, skip).plan()),
                expected,
                "{sql} {skip:?}"
            );
        }
    }
}

#[test]
fn an_order_that_selects_rows_stays_in_its_layer() {
    for rows in [
        "LIMIT 2",
        "LIMIT ALL",
        "OFFSET 0",
        "OFFSET 1",
        "OFFSET 1 LIMIT 2",
        "FETCH FIRST 2 ROWS ONLY",
        "FETCH FIRST 2 ROWS WITH TIES",
    ] {
        for skip in [None, Some(false)] {
            let sql = format!("SELECT a FROM (SELECT a FROM fixture.source ORDER BY a {rows}) t");
            assert_eq!(orders(compile(&sql, skip).plan()), 1, "{sql} {skip:?}");
        }
    }
}

#[test]
fn a_skipped_order_leaves_the_plan_of_the_unordered_query() {
    let shape = |sql: &str, skip| {
        let source = compile(sql, skip);
        let plan = source.plan();
        let mut nodes: Vec<_> = plan
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            // Pruning may leave a projection that passes its input through.
            .filter(|node| !matches!(node.kind, NodeKind::Project { .. }))
            .map(|node| {
                let kind = format!("{:?}", node.kind);
                let name = kind.split([' ', '(', '{']).next().unwrap().to_owned();
                (name, node.output.columns.len())
            })
            .collect();
        nodes.sort();
        (nodes, plan.edges().len())
    };
    let ordered = "SELECT a FROM (SELECT a FROM fixture.source ORDER BY a + b, k) t";
    let unordered = shape("SELECT a FROM (SELECT a FROM fixture.source) t", None);
    assert_eq!(shape(ordered, None), unordered);
    assert_ne!(shape(ordered, Some(false)), unordered);
}

#[test]
fn a_skipped_order_still_shapes_its_query_body() {
    let sql = "SELECT count(*) FROM (SELECT 1 FROM (VALUES 1, 2) t(x) ORDER BY count(*)) q";
    for skip in [None, Some(false)] {
        // The inner aggregate reduces two rows to the one row that is counted.
        let aggregates = count(compile(sql, skip).plan(), |kind| {
            matches!(kind, NodeKind::Aggregate { .. })
        });
        assert!(aggregates >= 2, "{skip:?}: {aggregates}");
    }
    for sql in [
        "SELECT * FROM (SELECT a AS x, b AS y FROM fixture.source ORDER BY a + b, 1) t",
        "SELECT x, x FROM (SELECT b AS x FROM fixture.source ORDER BY x, k) t",
        "SELECT * FROM ((SELECT a FROM fixture.source ORDER BY a + b)
         UNION ALL (SELECT k FROM fixture.source ORDER BY 1)) t",
        "SELECT * FROM (SELECT a, sum(b) FROM fixture.source GROUP BY a ORDER BY max(k)) t(x, y)",
    ] {
        let fields = |skip| {
            compile(sql, skip)
                .plan()
                .result_port()
                .unwrap()
                .fields
                .iter()
                .map(|field| (field.name.clone(), field.alias.clone(), field.ty.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(fields(None), fields(Some(false)), "{sql}");
    }
}

#[track_caller]
fn rejection(sql: &str, skip: Option<bool>) -> AnalyzeError {
    match try_compile(sql, skip) {
        Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) => error,
        Err(other) => panic!("{sql} {skip:?}: {other:?}"),
        Ok(_) => panic!("{sql} {skip:?}: accepted"),
    }
}

#[test]
fn a_skipped_order_is_still_analyzed() {
    use AnalyzeErrorKind::{ExpressionNotAggregate, TypeMismatch};
    for (inner, kind) in [
        ("SELECT a FROM fixture.source ORDER BY missing", None),
        ("SELECT a FROM fixture.source ORDER BY 2", None),
        (
            "SELECT a FROM fixture.source ORDER BY m",
            Some(TypeMismatch),
        ),
        ("SELECT DISTINCT a FROM fixture.source ORDER BY b", None),
        (
            "SELECT a FROM fixture.source GROUP BY a ORDER BY b",
            Some(ExpressionNotAggregate),
        ),
        (
            "SELECT max(b) FROM fixture.source ORDER BY a",
            Some(ExpressionNotAggregate),
        ),
    ] {
        let sql = format!("SELECT 1 FROM ({inner}) t");
        let [skipped, kept] = [None, Some(false)].map(|skip| rejection(&sql, skip));
        assert_eq!(skipped.kind(), kept.kind(), "{sql}");
        assert_eq!(skipped.message(), kept.message(), "{sql}");
        assert_eq!(skipped.span(), kept.span(), "{sql}");
        if let Some(kind) = kind {
            assert_eq!(skipped.kind(), kind, "{sql}");
        }
    }
}

#[test]
fn a_sort_key_cannot_read_a_name_of_several_output_columns() {
    // The last `x` of each statement is the ambiguous reference.
    for sql in [
        "SELECT a AS x, a AS x FROM fixture.source ORDER BY x",
        "SELECT a AS x, b AS X FROM fixture.source ORDER BY x",
        "SELECT * FROM (SELECT a AS x FROM fixture.source) l
         CROSS JOIN (SELECT b AS x FROM fixture.source) r ORDER BY x",
        "SELECT a AS x, b AS x FROM fixture.source UNION ALL SELECT 1, 2 ORDER BY x",
        "(SELECT a AS x, b AS x FROM fixture.source) ORDER BY x",
        "SELECT a AS x, b AS x FROM fixture.source ORDER BY 1 + x",
        "SELECT a AS x, b AS x FROM fixture.source ORDER BY rank() OVER (ORDER BY x)",
        "SELECT a AS x, a AS x FROM fixture.source GROUP BY a ORDER BY sum(x)",
        "SELECT a AS x, b AS x FROM fixture.source ORDER BY (SELECT x)",
    ] {
        let error = rejection(sql, None);
        assert_eq!(error.kind(), AnalyzeErrorKind::AmbiguousName, "{sql}");
        assert_eq!(error.message(), "Column 'x' is ambiguous", "{sql}");
        assert_eq!(
            error.span().map(|span| span.start()),
            sql.rfind('x'),
            "{sql}"
        );
    }
    // GROUPING keeps no position for its arguments, as in Trino.
    let error = rejection(
        "SELECT a AS x, a AS x FROM fixture.source GROUP BY a ORDER BY grouping(x)",
        None,
    );
    assert_eq!(error.kind(), AnalyzeErrorKind::AmbiguousName);
    assert_eq!(error.message(), "Column 'x' is ambiguous");
    // Only a reference to the shared name is a problem.
    for sql in [
        "SELECT a, a FROM fixture.source t ORDER BY t.a",
        "SELECT a, a FROM fixture.source ORDER BY 1",
        "SELECT a, a, b FROM fixture.source ORDER BY b",
        "SELECT a, a, rank() OVER (ORDER BY a) FROM fixture.source ORDER BY 3",
        "SELECT a, a FROM fixture.source WINDOW w AS (ORDER BY a) ORDER BY rank() OVER w",
        "SELECT a + 1 AS a FROM fixture.source ORDER BY a",
    ] {
        compile(sql, None);
    }
}

#[test]
fn a_grouped_order_reads_keys_aggregates_and_enclosing_columns() {
    for sql in [
        "SELECT a + 1 AS x FROM fixture.source GROUP BY a + 1 ORDER BY x * 2, a + 1, max(b)",
        "SELECT a FROM fixture.source GROUP BY ROLLUP(a) ORDER BY a + 1",
        // An enclosing column holds one value for all rows of the group.
        "SELECT * FROM fixture.source o, LATERAL
         (SELECT a FROM fixture.source s GROUP BY a ORDER BY o.k + a LIMIT 1) t",
    ] {
        for skip in [None, Some(false)] {
            assert!(orders(compile(sql, skip).plan()) > 0, "{sql} {skip:?}");
        }
    }
}

/// The statements that write rows, over the same source text.
mod write {
    use std::sync::Arc;

    use arrow::datatypes::DataType;
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
        ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteFieldToken,
        WriteTargetOrdinal,
    };
    use novarocks_physical_plan::{NodeKind, PipelineDopDomain, PlanVersionId};
    use novarocks_scalar_types::DecimalOverflowPolicy;
    use novarocks_sql::binding::SqlTableBindingAllocator;
    use novarocks_sql::compiler::{
        OptimizerWorkerCount, RootDistributionRequirement, SqlAnalyzeRequest,
        SqlAuthoredPhysicalPlan, SqlCompileControl, SqlCompileIntent, SqlCompiler,
        SqlOptimizeRequest, SqlPlannerTableSnapshot, SqlPlanningEnvironment, SqlQueryRootUse,
        SqlSessionContext, SqlStatementInput,
    };
    use novarocks_sql::planning::catalog::PlannerMemoryCatalog;
    use novarocks_sql::planning::dml::{
        ConnectorWriteInputBinding, DmlFinalPlanContext, DmlFinalWritePlanContext,
        DmlFinalizedConnectorReadSet, DmlFinalizedWriteTarget, DmlFinalizedWriteTargetSet,
        DmlStatisticsSnapshot, DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget,
        DmlWriteTargetField, compile_final_connector_write_plan,
    };
    use novarocks_sql::planning::mv::first_refresh::{
        SqlMvFirstRefreshAnalyzeContext, SqlMvFirstRefreshArtifact,
        analyze_mv_first_refresh_connector_write,
        compile_final_mv_first_refresh_connector_write_plan,
    };
    use novarocks_sql_testkit::{parse_query, sql_fixture_constant_policy};

    use super::{count, orders, settings};

    fn sink() -> DmlWritePlanInput {
        let column = ColumnDef {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: true,
            write_default: None,
            logical_type: None,
        };
        DmlWritePlanInput::try_new(
            DmlWriteSinkMode::Data,
            DmlWriteTarget {
                binding: SqlTableBindingAllocator::new_unique()
                    .unwrap()
                    .allocate()
                    .unwrap(),
                catalog: "iceberg".into(),
                namespace: "fixture".into(),
                table: "target".into(),
                fields: vec![DmlWriteTargetField {
                    storage_type: None,
                    token: ConnectorWriteFieldToken::from_bytes([1; 32]),
                    column: column.clone(),
                    is_hidden: false,
                }],
            },
            vec![column],
            ConnectorWriteInputBinding::RootOutputByOrdinal,
        )
        .unwrap()
    }

    fn ordinal() -> WriteTargetOrdinal {
        WriteTargetOrdinal::try_new(0).unwrap()
    }

    fn final_write() -> DmlFinalWritePlanContext {
        let handle = ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                ConnectorName::parse("iceberg").unwrap(),
                CatalogHandle::new(
                    CatalogName::parse("warehouse").unwrap(),
                    CatalogVersion::from_bytes([9; 32]),
                ),
                ConnectorCodecCategory::WriteHandle,
            ),
            vec![7].into(),
        );
        DmlFinalWritePlanContext::new(
            DmlFinalPlanContext::new(
                PlanVersionId::try_new([92; 16]).unwrap(),
                novarocks_physical_plan::PipelineDopRequest {
                    requested: 1,
                    domain: PipelineDopDomain {
                        min: 1,
                        max: 8,
                        requires_power_of_two: true,
                    },
                },
                DmlFinalizedConnectorReadSet::empty(),
            ),
            DmlFinalizedWriteTargetSet::try_new([DmlFinalizedWriteTarget {
                ordinal: ordinal(),
                handle: handle.into(),
            }])
            .unwrap(),
        )
    }

    fn written(
        sql: &str,
        root_use: SqlQueryRootUse,
        skip: Option<bool>,
    ) -> SqlAuthoredPhysicalPlan {
        let functions = installed![Value, Conversion];
        let catalog = PlannerMemoryCatalog::default();
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let control = SqlCompileControl::unbounded();
        let analyzed = SqlCompiler::analyze(
            SqlAnalyzeRequest::new(
                SqlStatementInput::parsed_query(parse_query(sql)),
                SqlCompileIntent::IcebergWrite {
                    root_distribution: RootDistributionRequirement::Any,
                },
                SqlSessionContext {
                    sql_semantics: Default::default(),
                    current_catalog: None,
                    current_database: "fixture".into(),
                    optimizer_settings: settings(skip),
                },
                SqlPlanningEnvironment::Distributed,
                &catalog,
                functions.metadata(),
                Arc::clone(&functions),
                None,
                sql_fixture_constant_policy(),
                control.clone(),
            )
            .with_root_use(root_use),
        )
        .unwrap()
        .into_pending()
        .unwrap();
        compile_final_connector_write_plan(
            SqlOptimizeRequest::new(
                analyzed,
                &DmlStatisticsSnapshot::empty(),
                OptimizerWorkerCount::UNKNOWN,
                control,
            ),
            sink(),
            ordinal(),
            &[],
            &settings(skip),
            final_write(),
            DecimalOverflowPolicy::OutputNull,
        )
        .unwrap()
    }

    fn refreshed(sql: &str, skip: Option<bool>) -> SqlAuthoredPhysicalPlan {
        let functions = installed![Value, Conversion];
        let catalog = PlannerMemoryCatalog::default();
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let control = SqlCompileControl::unbounded();
        let analyzed = analyze_mv_first_refresh_connector_write(
            SqlMvFirstRefreshArtifact::from_definition(*parse_query(sql)),
            SqlMvFirstRefreshAnalyzeContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "fixture".into(),
                optimizer_settings: settings(skip),
                environment: SqlPlanningEnvironment::Distributed,
                catalog: &catalog,
                functions: functions.metadata(),
                sealed_functions: Arc::clone(&functions),
                constant_policy: sql_fixture_constant_policy(),
                control: control.clone(),
                sink: sink(),
            },
            |_| panic!("VALUES has no table arguments"),
        )
        .unwrap();
        compile_final_mv_first_refresh_connector_write_plan(
            analyzed,
            &DmlStatisticsSnapshot::empty(),
            OptimizerWorkerCount::UNKNOWN,
            control,
            &[],
            ordinal(),
            final_write(),
        )
        .unwrap()
    }

    #[test]
    fn only_a_written_root_loses_its_order() {
        const ROWS: &str = "SELECT x FROM (VALUES BIGINT '3', BIGINT '1', BIGINT '2') v(x)";
        let nested = format!("SELECT x FROM ({ROWS} ORDER BY x) t ORDER BY x DESC");
        let limited = format!("SELECT x FROM ({ROWS} ORDER BY x) t ORDER BY x DESC LIMIT 2");
        for (sql, root_use, skipped) in [
            (&nested, Some(SqlQueryRootUse::WriteSource), 0),
            (&nested, Some(SqlQueryRootUse::Result), 1),
            // A refresh keeps the order of its definition.
            (&nested, None, 1),
            (&limited, Some(SqlQueryRootUse::WriteSource), 1),
            (&limited, None, 1),
        ] {
            for (skip, expected) in [(None, skipped), (Some(false), 2)] {
                let source = match root_use {
                    Some(root_use) => written(sql, root_use, skip),
                    None => refreshed(sql, skip),
                };
                let plan = source.plan();
                assert_eq!(orders(plan), expected, "{sql} {root_use:?} {skip:?}");
                let writers = count(plan, |kind| matches!(kind, NodeKind::TableWriter { .. }));
                assert_eq!(writers, 1, "{sql} {root_use:?} {skip:?}");
            }
        }
    }
}

#[test]
fn check_grouping_before_distinct_sort_key_membership() {
    for sql in [
        "SELECT a FROM fixture.source ORDER BY count(*)",
        "SELECT DISTINCT a FROM fixture.source ORDER BY count(*)",
        "SELECT DISTINCT a FROM fixture.source GROUP BY a ORDER BY b",
        "SELECT DISTINCT a FROM fixture.source GROUP BY a ORDER BY max(b), k",
        "SELECT (SELECT t.a) FROM fixture.source t ORDER BY count(*)",
        "SELECT 1 FROM fixture.source t ORDER BY (SELECT t.a), count(*)",
        "SELECT DISTINCT 1 FROM fixture.source t ORDER BY (SELECT t.a), count(*)",
        "SELECT a FROM fixture.source ORDER BY count(*) IN (SELECT BIGINT '1')",
        "SELECT a FROM fixture.source ORDER BY count(*) = ANY (SELECT BIGINT '1')",
    ] {
        let error = rejection(sql, None);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotAggregate,
            "{sql}: {error}"
        );
    }
    assert_eq!(
        rejection(
            "SELECT DISTINCT 1 FROM fixture.source ORDER BY count(*)",
            None
        )
        .kind(),
        AnalyzeErrorKind::ExpressionNotInDistinct
    );
    assert_eq!(
        rejection(
            "SELECT DISTINCT 1 FROM fixture.source t ORDER BY (SELECT 1), count(*)",
            None
        )
        .kind(),
        AnalyzeErrorKind::ExpressionNotInDistinct
    );
    compile(
        "SELECT 1 FROM fixture.source ORDER BY count(*) IN (SELECT BIGINT '1')",
        None,
    );
    compile(
        "SELECT (SELECT 1) FROM fixture.source ORDER BY count(*)",
        None,
    );
}
