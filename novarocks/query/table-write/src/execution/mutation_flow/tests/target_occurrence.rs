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

use super::*;
use novarocks_catalog::query_materializer::QueryLocalTableOverlay;
use novarocks_connector_types::{ConnectorValue, Domain, TupleDomain};
use novarocks_query::preparation::bindings::QueryTableBindingKey;

fn mutation_columns() -> Vec<ColumnDef> {
    vec![
        col("id"),
        col("v"),
        ColumnDef {
            data_type: DataType::Date32,
            ..col("d")
        },
    ]
}

fn singleton(column: &str, value: ConnectorValue) -> TupleDomain<String> {
    TupleDomain::with_column_domains(
        [(column.to_owned(), Domain::single_value(value).unwrap())].into(),
    )
    .unwrap()
}

// Observe the original bindings and offered domains before connector negotiation.
// A statement with no matching rows still needs its target for registration.
#[test]
fn mutation_targets_keep_their_binding_and_offer_equivalent_folded_endpoints() {
    use crate::test_functions::{Conversion, Numeric, Value, installed};
    let sealed = installed(&[&Numeric, &Value, &Conversion]);
    let columns = mutation_columns();
    let mut target = iceberg_target();
    target.catalog = "default_catalog".into();
    target.namespace = novarocks_catalog_types::naming::DEFAULT_DATABASE.into();

    let delete_and_update = |predicate: &str| {
        let delete = test_query(&format!(
            "SELECT _file, _pos, _spec_id, _partition FROM t WHERE {predicate}"
        ));
        let delete_domains = target_scan_domains(
            &sealed,
            &format!("DELETE WHERE {predicate}"),
            delete,
            DmlChangeStreamKind::Delete {
                position_input: [0, 1, 2, 3],
            },
            None,
        );
        let sql = format!("UPDATE t SET v = 99 WHERE {predicate}");
        let (query, kind, assertion) = build_update_mor_producer(
            &target,
            &prepared_update(&sql),
            None,
            &columns,
            "main",
            MutationIdentity::Lineage,
        )
        .unwrap();
        let update_domains = target_scan_domains(&sealed, &sql, query, kind, assertion);
        [delete_domains, update_domains]
    };
    delete_and_update("FALSE");
    let date = delete_and_update("d = DATE '2020-06-01'");
    let june_first = singleton("d", ConnectorValue::Date(18_414));
    assert_eq!(date, [june_first.clone(), june_first.clone()]);
    for cast in ["CAST", "TRY_CAST"] {
        assert_eq!(
            delete_and_update(&format!("d = {cast}('2020-06-01' AS DATE)")),
            date,
            "{cast}"
        );
    }
    let one = singleton("id", ConnectorValue::BigInt(1));
    let integer = delete_and_update("id = BIGINT '1'");
    assert_eq!(integer, [one.clone(), one]);
    assert_eq!(
        delete_and_update("id = 9223372036854775807 - 9223372036854775806"),
        integer
    );

    let merge = |on: &str| {
        let sql = format!(
            "MERGE INTO t AS t USING (SELECT id, v, d FROM s WHERE d = DATE '2020-06-02') AS src \
             ON t.id = src.id AND {on} WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.v, src.d)"
        );
        let stmt = prepared_merge(&sql);
        let inserts =
            resolve_merge_insert_columns(&stmt.not_matched.as_ref().unwrap().action, &columns)
                .unwrap();
        let (query, kind, assertion) = build_merge_mor_producer(
            &target,
            &stmt,
            None,
            &columns,
            Some(&inserts),
            "main",
            MutationIdentity::Lineage,
        )
        .unwrap();
        target_scan_domains(&sealed, &sql, query, kind, assertion)
    };
    merge("FALSE");
    // LEFT JOIN can leave the target's condition in ON. Even then, the
    // source's June 2 constraint must never be applied to the target.
    let literal = merge("t.d = DATE '2020-06-01'");
    assert!(literal.is_all() || literal == june_first, "{literal:?}");
    assert_eq!(merge("t.d = CAST('2020-06-01' AS DATE)"), literal);
    assert_eq!(merge("t.d = TRY_CAST('2020-06-01' AS DATE)"), literal);
}

/// The reads one mutation requests, with the bindings of `t` and `s`.
struct MutationScans {
    needs: Box<[novarocks_sql::compiler::ConnectorReadNeed]>,
    target: novarocks_sql::binding::SqlTableBindingId,
    source: novarocks_sql::binding::SqlTableBindingId,
}

fn compile_mutation_scans(
    sealed: &Arc<novarocks_functions::PureEngineFunctionCatalog>,
    query: ast::Query,
    kind: DmlChangeStreamKind,
    assertion: Option<DmlPreExpandKeyedAssert>,
) -> Result<MutationScans, novarocks_sql::compiler::SqlCompileError> {
    use novarocks_catalog_types::naming::DEFAULT_DATABASE;
    use novarocks_connector_api::connector::ConnectorMutationRouteInput;
    use novarocks_connector_api::connector::write_stack::{
        ConnectorWriteColocation, ConnectorWriteLayoutPreference, ConnectorWriteRouteRequirements,
    };
    use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};
    use novarocks_connector_types::{ConnectorWriteFieldToken, WriteTargetOrdinal};
    use novarocks_sql::compiler::{
        OptimizerWorkerCount, SqlAnalyzeRequest, SqlCompileControl, SqlCompileIntent, SqlCompiler,
        SqlOptimizeRequest, SqlPlannerTableSnapshot, SqlPlanningEnvironment, SqlSessionContext,
        SqlStatementInput,
    };
    use novarocks_sql::planning::catalog::{
        ConnectorReadTableFacts, PlannerTableProvider, ResolvedAnalyzerTable,
        materialize_connector_read_table,
    };
    use novarocks_sql::planning::dml::{
        ConnectorWriteInputBinding, DmlChangeStreamStatisticsTarget, DmlStatisticsEvidence,
        DmlStatisticsSnapshot, DmlWritePlanInput, DmlWritePlanShape, DmlWriteTarget,
        DmlWriteTargetField, begin_final_dml_change_stream,
    };

    let columns = mutation_columns();
    let lineage = [col("_row_id"), col("_last_updated_sequence_number")];
    let locator = [
        ColumnDef {
            data_type: DataType::Utf8,
            ..col("_file")
        },
        col("_pos"),
    ];
    let mut read_columns = columns.clone();
    read_columns.extend(lineage.clone());
    read_columns.extend(locator.iter().cloned().map(|mut column| {
        column.nullable = false;
        column
    }));
    read_columns.push(ColumnDef {
        data_type: DataType::Int32,
        nullable: false,
        ..col("_spec_id")
    });
    read_columns.push(ColumnDef {
        data_type: DataType::Struct(
            vec![arrow::datatypes::Field::new(
                "bucket",
                DataType::Int32,
                true,
            )]
            .into(),
        ),
        ..col("_partition")
    });
    struct MutationCatalog {
        target: ResolvedAnalyzerTable,
        source: ResolvedAnalyzerTable,
    }
    impl PlannerTableProvider for MutationCatalog {
        fn resolve_table_for_analysis(
            &self,
            _catalog: Option<&str>,
            _database: &str,
            table: &str,
        ) -> Result<ResolvedAnalyzerTable, String> {
            match table {
                "t" => Ok(self.target.clone()),
                "s" => Ok(self.source.clone()),
                _ => Err(format!("unknown test table {table}")),
            }
        }
    }
    let mut allocator = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    let target_id = allocator.allocate().unwrap();
    let source_id = allocator.allocate().unwrap();
    let table = |name: &str, binding, columns: Vec<ColumnDef>| {
        let schema = Arc::new(arrow::datatypes::Schema::new(
            columns
                .iter()
                .map(|column| {
                    arrow::datatypes::Field::new(
                        &column.name,
                        column.data_type.clone(),
                        column.nullable,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        materialize_connector_read_table(ConnectorReadTableFacts {
            catalog: "default_catalog".into(),
            namespace: DEFAULT_DATABASE.into(),
            table: name.into(),
            columns,
            iceberg_row_lineage_metadata_columns: Vec::new(),
            schema,
            binding,
            selector: novarocks_connector_types::ConnectorReadSelector::Current,
            planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
        })
        .unwrap()
        .into_resolved_table()
    };
    let catalog = MutationCatalog {
        target: table("t", target_id, read_columns),
        source: table("s", source_id, columns.clone()),
    };
    let snapshot = SqlPlannerTableSnapshot::new(&catalog);
    let functions = sealed.metadata();
    let mut route = |ordinal, mode, effect, fields: Vec<ColumnDef>, inputs: &[u32]| {
        let ordinal = WriteTargetOrdinal::try_new(ordinal).unwrap();
        let target_fields = fields
            .iter()
            .enumerate()
            .map(|(index, column)| DmlWriteTargetField {
                storage_type: None,
                token: ConnectorWriteFieldToken::from_bytes([index as u8 + 1; 32]),
                column: column.clone(),
                is_hidden: column.name.starts_with('_'),
            })
            .collect::<Vec<_>>();
        let inputs = target_fields
            .iter()
            .zip(inputs)
            .map(|(field, input)| ConnectorMutationRouteInput::new(field.token, *input))
            .collect();
        DmlChangeStreamRoute {
            requirements: ConnectorWriteRouteRequirements {
                colocation: ConnectorWriteColocation::None,
                layout: ConnectorWriteLayoutPreference::None,
            },
            route_id: ConnectorWriteRouteId::from_bytes([ordinal.get() as u8 + 1; 32]),
            write_target_ordinal: ordinal,
            accepted_effects: vec![effect],
            input_ordinals: inputs,
            sink: DmlWritePlanInput::try_new(
                mode,
                DmlWriteTarget {
                    binding: allocator.allocate().unwrap(),
                    catalog: "default_catalog".into(),
                    namespace: DEFAULT_DATABASE.into(),
                    table: "t".into(),
                    fields: target_fields,
                },
                fields,
                ConnectorWriteInputBinding::RootOutputByOrdinal,
            )
            .unwrap(),
        }
    };
    use ConnectorRowMutationEffect::{Delete, Insert, Replace};
    use DmlWriteSinkMode::{Data, DeletionVectors, RowLineageData};
    let is_merge = matches!(&kind, DmlChangeStreamKind::Merge { .. });
    let routes = match &kind {
        DmlChangeStreamKind::Delete { .. } => {
            vec![route(0, DeletionVectors, Delete, locator.to_vec(), &[0, 1])]
        }
        DmlChangeStreamKind::Update { .. } => {
            let mut after = columns;
            after.extend(lineage);
            vec![
                route(0, RowLineageData, Replace, after, &[0, 1, 2, 3, 4]),
                route(1, DeletionVectors, Replace, locator.to_vec(), &[5, 6]),
            ]
        }
        DmlChangeStreamKind::Merge { .. } => vec![route(0, Data, Insert, columns, &[0, 1, 2])],
    };
    let control = SqlCompileControl::unbounded();
    let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
        SqlStatementInput::parsed_query(Box::new(query)),
        SqlCompileIntent::ChangeStreamWrite,
        SqlSessionContext {
            current_catalog: None,
            current_database: DEFAULT_DATABASE.into(),
            optimizer_settings: dml_change_stream_optimizer_settings(),
            sql_semantics: Default::default(),
        },
        SqlPlanningEnvironment::Distributed,
        &snapshot,
        functions,
        sealed.clone(),
        None,
        novarocks_query::preparation::testing::test_constant_policy(),
        control.clone(),
    ))?
    .into_pending()?;
    let statistics_targets = routes
        .iter()
        .map(|route| DmlChangeStreamStatisticsTarget {
            write_target_ordinal: route.write_target_ordinal,
            requirements: Vec::new(),
        })
        .collect();
    let bindings = [(target_id, "mutation target")]
        .into_iter()
        .chain(is_merge.then_some((source_id, "merge source")));
    let statistics = DmlStatisticsSnapshot::from_evidence(bindings.map(|(binding, label)| {
        DmlStatisticsEvidence::Missing {
            binding,
            label: label.into(),
            reason: "fixture has no table statistics".into(),
        }
    }));
    let (_, needs) = begin_final_dml_change_stream(
        DmlChangeStreamCompileRequest {
            optimize_request: SqlOptimizeRequest::new(
                analyzed,
                &statistics,
                OptimizerWorkerCount::UNKNOWN,
                control,
            ),
            kind,
            routes,
            statistics_targets,
            pre_expand_keyed_assert: assertion,
            shape: DmlWritePlanShape::Dataflow,
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: novarocks_physical_plan::PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
        },
    )?;
    Ok(MutationScans {
        needs,
        target: target_id,
        source: source_id,
    })
}

/// An expression of 5,000 levels, far beyond what a 2 MiB stack holds.
fn deep_mutation_expression(shape: &str, column: &str) -> String {
    const DEPTH: usize = 5_000;
    match shape {
        "add" => format!("{column}{}", format!(" + {column}").repeat(DEPTH)),
        "case" => format!(
            "{}{column}{}",
            format!("CASE WHEN {column} > 0 THEN ").repeat(DEPTH),
            " ELSE 0 END".repeat(DEPTH)
        ),
        _ => unreachable!("unknown shape {shape}"),
    }
}

/// Every user expression position of UPDATE and MERGE either plans or
/// reports a typed resource refusal without exhausting the planning stack.
#[test]
fn deep_mutation_expressions_plan_or_are_refused_on_a_small_stack() {
    use crate::test_functions::{Conversion, Numeric, Value, installed};
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_sql::compiler::SqlCompileError;

    fn check(position: &str, sql: &str) {
        let sealed = installed(&[&Numeric, &Value, &Conversion]);
        let columns = mutation_columns();
        let mut target = iceberg_target();
        target.catalog = "default_catalog".into();
        target.namespace = novarocks_catalog_types::naming::DEFAULT_DATABASE.into();
        let (query, kind, assertion) = if sql.starts_with("UPDATE") {
            build_update_mor_producer(
                &target,
                &prepared_update(sql),
                None,
                &columns,
                "main",
                MutationIdentity::Lineage,
            )
        } else {
            let stmt = prepared_merge(sql);
            let inserts =
                resolve_merge_insert_columns(&stmt.not_matched.as_ref().unwrap().action, &columns)
                    .unwrap();
            build_merge_mor_producer(
                &target,
                &stmt,
                None,
                &columns,
                Some(&inserts),
                "main",
                MutationIdentity::Lineage,
            )
        }
        .unwrap();
        match compile_mutation_scans(&sealed, query, kind, assertion) {
            Ok(scans) => assert!(!scans.needs.is_empty(), "{position}"),
            Err(SqlCompileError::ResourceExhausted) => {}
            Err(SqlCompileError::CompilationSource(source)) => assert_eq!(
                source.failure_fact().class(),
                FailureClass::Resource,
                "{position}: {source:?}"
            ),
            Err(error) => panic!("{position}: {error}"),
        }
    }

    std::thread::scope(|scope| {
        for shape in ["add", "case"] {
            let target = deep_mutation_expression(shape, "v");
            let source = deep_mutation_expression(shape, "src.v");
            let merge = |on: &str, when: &str, value: &str| {
                format!(
                    "MERGE INTO t AS t USING (SELECT id, v, d FROM s) AS src ON t.id = src.id{on} \
                     WHEN NOT MATCHED{when} THEN INSERT VALUES (src.id, {value}, src.d)"
                )
            };
            for (position, sql) in [
                (
                    "UPDATE SET",
                    format!("UPDATE t SET v = {target} WHERE id = 1"),
                ),
                (
                    "UPDATE WHERE",
                    format!("UPDATE t SET v = 1 WHERE {target} > 0"),
                ),
                (
                    "MERGE ON",
                    merge(&format!(" AND {source} > 0"), "", "src.v"),
                ),
                (
                    "MERGE WHEN",
                    merge("", &format!(" AND {source} > 0"), "src.v"),
                ),
                ("MERGE INSERT", merge("", "", &source)),
            ] {
                std::thread::Builder::new()
                    .stack_size(2 * 1024 * 1024)
                    .spawn_scoped(scope, move || check(&format!("{shape} {position}"), &sql))
                    .unwrap();
            }
        }
    });
}

fn target_scan_domains(
    sealed: &Arc<novarocks_functions::PureEngineFunctionCatalog>,
    label: &str,
    query: ast::Query,
    kind: DmlChangeStreamKind,
    assertion: Option<DmlPreExpandKeyedAssert>,
) -> TupleDomain<String> {
    let is_merge = matches!(&kind, DmlChangeStreamKind::Merge { .. });
    let MutationScans {
        needs,
        target: target_id,
        source: source_id,
    } = compile_mutation_scans(sealed, query, kind, assertion)
        .unwrap_or_else(|error| panic!("{label}: {error}"));
    assert_eq!(needs.len(), if is_merge { 2 } else { 1 }, "{label}");
    let domains = |table: &str, binding| {
        let need = needs
            .iter()
            .find(|need| need.relation().relation().table == table)
            .unwrap_or_else(|| panic!("{label} must keep {table}"));
        assert_eq!(need.binding(), binding, "{label} binding for {table}");
        need.filter()
            .summary()
            .transform_keys(|&ordinal| Some(need.columns()[ordinal as usize].name().to_owned()))
    };
    if is_merge {
        assert_eq!(
            domains("s", source_id),
            singleton("d", ConnectorValue::Date(18_415)),
            "{label}"
        );
    }
    domains("t", target_id)
}

fn mutation_reads(query: ast::Query) -> Vec<novarocks_sql::compiler::AccessRecord> {
    use novarocks_sql::compiler::{
        CatalogRelationFact, SqlCompileControl, SqlCompileIntent, SqlDmlAnalysisProgress,
        SqlDmlCatalogPreparation, SqlSessionContext, SqlStatementInput,
    };
    use novarocks_sql::planning::catalog::{
        ConnectorReadTableFacts, materialize_connector_read_table,
    };
    let mut allocator = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    let mut preparation = SqlDmlCatalogPreparation::try_new_for_intent(
        SqlStatementInput::parsed_query(Box::new(query)),
        SqlSessionContext {
            current_catalog: Some("ice".into()),
            current_database: "db1".into(),
            optimizer_settings: dml_change_stream_optimizer_settings(),
            sql_semantics: Default::default(),
        },
        SqlCompileControl::unbounded(),
        SqlCompileIntent::ChangeStreamWrite,
    )
    .unwrap();
    while !preparation.needs().is_empty() {
        let facts = preparation
            .needs()
            .iter()
            .map(|need| {
                let table = need.relation();
                let columns = vec![col("id"), col("v")];
                let hidden = vec![
                    typed_col("_file", DataType::Utf8),
                    col("_pos"),
                    col("_row_id"),
                    col("_last_updated_sequence_number"),
                    typed_col("_spec_id", DataType::Int32),
                    col("_partition"),
                ];
                let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(
                    columns
                        .iter()
                        .chain(&hidden)
                        .map(|field| {
                            arrow::datatypes::Field::new(
                                &field.name,
                                field.data_type.clone(),
                                field.nullable,
                            )
                        })
                        .collect::<Vec<_>>(),
                ));
                let resolved = materialize_connector_read_table(ConnectorReadTableFacts {
                    catalog: table.catalog.clone(),
                    namespace: table.namespace.clone(),
                    table: table.table.clone(),
                    columns,
                    iceberg_row_lineage_metadata_columns: hidden,
                    schema,
                    binding: allocator.allocate().unwrap(),
                    selector: novarocks_connector_types::ConnectorReadSelector::Current,
                    planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
                })
                .unwrap()
                .into_resolved_table();
                CatalogRelationFact::resolved(need, resolved).unwrap()
            })
            .collect::<Vec<_>>();
        preparation = preparation
            .continue_catalog(facts.into_boxed_slice())
            .unwrap();
    }
    use crate::test_functions::{Numeric, Value, installed};
    let sealed = installed(&[&Numeric, &Value]);
    let SqlDmlAnalysisProgress::Ready(mut bound) = preparation
        .begin_analysis(
            sealed.metadata(),
            sealed.clone(),
            novarocks_query::preparation::testing::test_constant_policy(),
        )
        .unwrap()
    else {
        panic!("table sequence unexpected")
    };
    bound.take_relation_access()
}

#[tokio::test]
async fn update_reads_only_user_references_even_when_replacing_the_whole_row() {
    use novarocks_access_control::{AccessError, AccessSubject, CatalogAction, StatementAccess};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let policy = std::sync::Arc::new(TestPolicy::default());
    policy.decide(|_, call| match call {
        Call::Catalog(_, CatalogAction::SelectFromColumns { columns, .. })
            if columns.contains("v") || columns.contains("_pos") =>
        {
            Err(AccessError::Denied("source column".into()))
        }
        _ => Ok(()),
    });
    let access = StatementAccess {
        subject: AccessSubject::new("alice", vec![]).unwrap(),
        policy,
    };
    let stop = novarocks_resource_api::stop::StopSource::new();
    for (sql, column, allowed) in [
        ("UPDATE ice.db1.t SET v = 99 WHERE id = 1", "id", true),
        ("UPDATE ice.db1.t SET v = 99 WHERE v = 1", "v", false),
        ("UPDATE ice.db1.t SET v = 99 WHERE _pos = 1", "_pos", false),
        ("UPDATE ice.db1.t SET v = v", "v", false),
    ] {
        let (query, _, _) = build_update_mor_producer(
            &iceberg_target(),
            &prepared_update(sql),
            Some("ice"),
            &[col("id"), col("v")],
            "main",
            MutationIdentity::Lineage,
        )
        .unwrap();
        let reads = mutation_reads(query);
        assert_eq!(reads.len(), 1, "{sql}");
        assert_eq!(
            reads[0].relation().unwrap().columns,
            [column.to_owned()].into(),
            "{sql}"
        );
        let result = novarocks_query::preparation::access_checks::check_access_record(
            &stop.view(),
            &access,
            &reads[0],
        )
        .await;
        assert_eq!(result.is_ok(), allowed, "{sql}");
    }
}

#[test]
fn merge_keeps_the_user_source_occurrence_and_drops_generated_target_inputs() {
    let stmt = prepared_merge(
        "MERGE INTO ice.db1.t AS d USING ice.db1.s AS s ON d.id=s.id WHEN MATCHED AND s.v=2 THEN UPDATE SET v=s.v",
    );
    let (query, _, _) = build_merge_mor_producer(
        &iceberg_target(),
        &stmt,
        Some("ice"),
        &[col("id"), col("v")],
        None,
        "main",
        MutationIdentity::Lineage,
    )
    .unwrap();
    let reads = mutation_reads(query);
    let source = reads
        .iter()
        .find(|read| read.relation().unwrap().relation.table == "s")
        .unwrap();
    let target = reads
        .iter()
        .find(|read| read.relation().unwrap().relation.table == "t")
        .unwrap();
    let overlay = mutation_overlay(&iceberg_target(), "main");
    assert!(overlay.mutation_access(target).is_some());
    assert!(overlay.mutation_access(source).is_none());
    assert_ne!(source.span, SYNTHETIC);
    assert_eq!(
        source.relation().unwrap().columns,
        ["id".to_owned(), "v".to_owned()].into()
    );
    assert_eq!(target.relation().unwrap().columns, ["id".to_owned()].into());
}

fn mutation_overlay(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    branch: &str,
) -> QueryLocalTableOverlay {
    QueryLocalTableOverlay::for_catalog(
        &target.catalog,
        &target.namespace,
        &target.table,
        QueryTableBindingKey::strict_base(&target.catalog, &target.namespace, &target.table),
        |_| panic!("authorization never materializes a scan"),
    )
    .with_mutation_target("t", Some(branch.to_owned()))
}

#[test]
fn delete_predicate_and_isolated_update_use_the_real_target_and_branch_only_for_generated_scans() {
    use crate::execution::delete::absorption::predicate_query;
    let original = iceberg_target();
    let mut isolated = original.clone();
    isolated.table = "__nr_mutation_target_01".into();
    for target in [&original, &isolated] {
        let overlay = mutation_overlay(target, "dev");
        let query = predicate_query(target, Some(test_expr("id=1"))).unwrap();
        let reads = mutation_reads(query);
        assert_eq!(reads.len(), 1);
        let read = &reads[0];
        let actual = overlay.mutation_access(read).unwrap();
        assert_eq!(actual.relation().unwrap().relation.table, "t");
        assert_eq!(actual.relation().unwrap().branch.as_deref(), Some("dev"));
        assert_eq!(actual.relation().unwrap().columns, ["id".to_owned()].into());
        let mut user_read = read.clone();
        user_read.span = novarocks_sql_parser::Span::new(1, 3);
        assert!(overlay.mutation_access(&user_read).is_none());
        let mut other_catalog = read.clone();
        let novarocks_sql::compiler::AccessTarget::Relation(fields) = &mut other_catalog.target
        else {
            panic!()
        };
        fields.relation.catalog = "elsewhere".into();
        assert!(overlay.mutation_access(&other_catalog).is_none());
    }
}
