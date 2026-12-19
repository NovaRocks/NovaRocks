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

//! Real completion transitions for stored-view dependency closure.

use super::super::*;
use crate::compiler::{
    CatalogRelationFact, CatalogRelationNeed, CatalogTimeTravelResolution, CompletionLimits,
    SqlCapturedCatalogPreparation,
};
use crate::testkit::completion::{selection_reference_facts, view_definition as definition};
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;

#[test]
fn rewrite_catalog_dependencies_follow_the_executable_view_closure() {
    use crate::catalog::TableLookupMode;

    let control = SqlCompileControl::unbounded();
    let mut state = CatalogCompletionState::try_new(
        query("SELECT x FROM v0"),
        Some("ice"),
        "test",
        TableLookupMode::SchemaOnly,
        0,
    )
    .unwrap();
    let [root] = state.needs() else {
        panic!("expected the executable query root");
    };
    assert_eq!(root.relation().table, "v0");

    let root = CatalogRelationFact::view(root, definition(root, "SELECT x FROM v1")).unwrap();
    state
        .accept_facts(vec![root].into_boxed_slice(), &control)
        .unwrap();
    let [child] = state.needs() else {
        panic!("expected the executable view expansion");
    };
    assert_eq!(child.relation().table, "v1");

    let child = CatalogRelationFact::view(child, definition(child, "SELECT 1 AS x")).unwrap();
    state
        .accept_facts(vec![child].into_boxed_slice(), &control)
        .unwrap();
    assert!(state.needs().is_empty());
    assert!(state.rewrite_relations().is_empty());
    let catalog = state.rewrite_catalog().unwrap();
    assert!(
        crate::catalog::PlannerTableProvider::resolve_view_for_analysis(
            &catalog,
            Some("ice"),
            "test",
            "v0"
        )
        .is_err(),
        "a session view is never a qualified definition source"
    );
}
fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
    novarocks_sql_parser::parser::parse_query(sql).unwrap()
}

#[test]
fn schema_only_closure_uses_current_exchange_bytes_instead_of_accumulating_old_rounds() {
    use crate::compiler::completion_catalog::CatalogCompletionState;
    let control = SqlCompileControl::unbounded();
    let mut state = CatalogCompletionState::try_new(
        query("SELECT x FROM v0"),
        Some("iceberg"),
        "db",
        crate::catalog::TableLookupMode::SchemaOnly,
        0,
    )
    .unwrap()
    .with_exchange_budget(CompletionLimits::try_new(1, 20, 8192).unwrap())
    .unwrap();
    for ordinal in 0..8 {
        let [need] = state.needs() else {
            panic!("one child")
        };
        let body = if ordinal == 7 {
            "SELECT 1 AS x".into()
        } else {
            format!("SELECT x FROM v{}", ordinal + 1)
        };
        let body = format!("{body} /* {} */", "retained declaration".repeat(150));
        let fact = CatalogRelationFact::view(need, definition(need, &body)).unwrap();
        state.accept_facts(vec![fact].into(), &control).unwrap();
    }
    assert!(state.needs().is_empty());
    state.completed_catalog().unwrap();
}

fn selection_table(
    need: &CatalogRelationNeed,
    ordinal: u32,
    snapshot: Option<i64>,
    data_type: arrow::datatypes::DataType,
) -> crate::catalog::ResolvedAnalyzerTable {
    use crate::planner::table::*;
    crate::catalog::ResolvedAnalyzerTable::from_planner(
        Some(&need.relation().catalog),
        &need.relation().namespace,
        TableDef {
            name: need.relation().table.clone(),
            columns: vec![novarocks_catalog_types::schema::ColumnDef {
                name: "x".into(),
                data_type,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                crate::binding::SqlTableBindingId::new_for_test(ordinal),
                SqlTableIdentity::try_new(
                    need.relation().catalog.clone(),
                    need.relation().namespace.clone(),
                    need.relation().table.clone(),
                )
                .unwrap(),
                match snapshot {
                    Some(snapshot) => SqlScanKind::FrozenInputSet {
                        version: SqlTableVersionSelector::Snapshot(snapshot),
                    },
                    None => SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    },
                },
            )),
        },
    )
}

fn selected_answer(need: &CatalogRelationNeed, ordinal: u32) -> CatalogRelationFact {
    let CatalogTimeTravelResolution::Selected(binding) = need
        .resolve_time_travel(&selection_reference_facts())
        .unwrap()
    else {
        panic!("known reference")
    };
    let data_type = if binding.snapshot_id() == 10 {
        arrow::datatypes::DataType::Int32
    } else {
        arrow::datatypes::DataType::Int64
    };
    CatalogRelationFact::resolved_selected(
        need,
        selection_table(need, ordinal, Some(binding.snapshot_id()), data_type),
        &binding,
    )
    .unwrap()
}

#[test]
fn selected_fact_requires_the_same_sql_request_and_actual_historical_selector() {
    let source = SqlCapturedCatalogPreparation::try_new(
        query("SELECT a.x FROM ice.db.orders FOR VERSION AS OF 10 a JOIN ice.db.orders FOR VERSION AS OF 20 b ON 1=1"),
        Some("ice"), "db", SqlCompileControl::unbounded(),
    ).unwrap();
    let [first, second] = source.needs() else {
        panic!("two snapshots")
    };
    let CatalogTimeTravelResolution::Selected(binding) = first
        .resolve_time_travel(&selection_reference_facts())
        .unwrap()
    else {
        panic!("known snapshot")
    };
    for snapshot in [None, Some(20)] {
        assert!(
            CatalogRelationFact::resolved_selected(
                first,
                selection_table(first, 1, snapshot, arrow::datatypes::DataType::Int32),
                &binding
            )
            .is_err()
        );
        assert!(
            CatalogRelationFact::resolved_captured_snapshot(
                first,
                selection_table(first, 1, snapshot, arrow::datatypes::DataType::Int32)
            )
            .is_err()
        );
    }
    CatalogRelationFact::resolved_captured_snapshot(
        first,
        selection_table(first, 1, Some(10), arrow::datatypes::DataType::Int32),
    )
    .unwrap();
    for sql in [
        "SELECT x FROM ice.db.orders FOR VERSION AS OF 'backup'",
        "SELECT x FROM ice.db.orders FOR TIMESTAMP AS OF 1000",
    ] {
        let source = SqlCapturedCatalogPreparation::try_new(
            query(sql),
            Some("ice"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let need = &source.needs()[0];
        assert!(
            CatalogRelationFact::resolved_captured_snapshot(
                need,
                selection_table(need, 1, Some(10), arrow::datatypes::DataType::Int32)
            )
            .is_err()
        );
    }
    assert!(
        CatalogRelationFact::resolved_selected(
            second,
            selection_table(second, 2, Some(10), arrow::datatypes::DataType::Int32),
            &binding
        )
        .is_err()
    );
    assert!(
        CatalogRelationFact::resolved(
            first,
            selection_table(first, 1, Some(10), arrow::datatypes::DataType::Int32)
        )
        .is_err()
    );
    assert!(CatalogRelationFact::view(first, definition(first, "SELECT 1 AS x")).is_err());
    let another_relation = SqlCapturedCatalogPreparation::try_new(
        query("SELECT x FROM ice.other.orders FOR VERSION AS OF 10"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let other_need = &another_relation.needs()[0];
    assert!(
        CatalogRelationFact::resolved_selected(
            other_need,
            selection_table(other_need, 3, Some(10), arrow::datatypes::DataType::Int32),
            &binding
        )
        .is_err()
    );
    let fact = selected_answer(first, 1);
    let Err(captured) = source.capture(&[fact]) else {
        panic!("one snapshot cannot answer two exact needs")
    };
    assert!(
        captured
            .to_string()
            .contains("did not answer every exact request")
    );
    let wrong_source = SqlCapturedCatalogPreparation::try_new(
        query("SELECT x FROM ice.db.orders FOR VERSION AS OF 20"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    // Another capture can have the same need ordinal and relation. Its
    // snapshot request still cannot answer this capture's first need.
    let wrong = selected_answer(&wrong_source.needs()[0], 2);
    let Err(error) = source.capture(&[wrong]) else {
        panic!("another selected request cannot answer this capture")
    };
    assert!(
        error
            .to_string()
            .contains("does not match its exact request")
    );
}

#[test]
fn historical_schemas_keep_physical_names_aliases_and_separate_occurrence_ids() {
    use arrow::datatypes::DataType as D;
    let sql = "SELECT a.x AS older, b.x AS newer, c.x AS now, d.x AS repeated FROM ice.db.orders FOR VERSION AS OF 10 a JOIN ice.db.orders FOR VERSION AS OF 20 b ON 1=1 JOIN ice.db.orders c ON 1=1 JOIN ice.db.orders FOR VERSION AS OF 10 d ON 1=1";
    let source = SqlCapturedCatalogPreparation::try_new(
        query(sql),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(source.needs().len(), 3);
    let facts = source
        .needs()
        .iter()
        .enumerate()
        .map(|(ordinal, need)| {
            if need.version().is_some() {
                selected_answer(need, ordinal as u32 + 1)
            } else {
                CatalogRelationFact::resolved(
                    need,
                    selection_table(need, ordinal as u32 + 1, None, D::Utf8),
                )
                .unwrap()
            }
        })
        .collect::<Vec<_>>();
    let source = source.continue_catalog(facts.into_boxed_slice()).unwrap();
    let captured = source.capture(&[]).unwrap();
    let (analyzed, _, _) =
        crate::analyzer::analyze(sql_catalog![Value], &query(sql), captured.provider(), "db")
            .unwrap();
    assert_eq!(
        analyzed
            .output_columns
            .iter()
            .map(|field| field.value_type.data_type())
            .collect::<Vec<_>>(),
        vec![&D::Int32, &D::Int64, &D::Utf8, &D::Int32]
    );
    assert_ne!(
        analyzed.output_columns[0].column_id,
        analyzed.output_columns[3].column_id
    );
    for sql in [
        "SELECT orders.x FROM ice.db.orders FOR VERSION AS OF 10",
        "SELECT x FROM ice.db.orders FOR VERSION AS OF 10",
        "SELECT orders.* FROM ice.db.orders FOR VERSION AS OF 10",
    ] {
        let source = SqlCapturedCatalogPreparation::try_new(
            query(sql),
            Some("ice"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let fact = selected_answer(&source.needs()[0], 1);
        let source = source.continue_catalog(vec![fact].into()).unwrap();
        let captured = source.capture(&[]).unwrap();
        let (analyzed, _, _) =
            crate::analyzer::analyze(sql_catalog![Value], &query(sql), captured.provider(), "db")
                .unwrap();
        assert_eq!(analyzed.output_columns[0].value_type.data_type(), &D::Int32);
    }
}

#[test]
fn saved_view_selection_uses_saved_context_and_preserves_semantic_refusal_layers() {
    use std::error::Error;
    for body in [
        "SELECT x FROM orders FOR VERSION AS OF 'backup'",
        "SELECT x FROM orders FOR VERSION AS OF 'missing'",
    ] {
        let sql = "SELECT x FROM v0";
        let source = SqlCapturedCatalogPreparation::try_new(
            query(sql),
            Some("caller"),
            "outside",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let mut view = definition(&source.needs()[0], body);
        Arc::make_mut(&mut view).default_catalog = "ice".into();
        Arc::make_mut(&mut view).default_database = "history".into();
        Arc::make_mut(&mut Arc::make_mut(&mut view).columns)[0].value_type =
            FunctionValueType::new(arrow::datatypes::DataType::Int32, false);
        let first = CatalogRelationFact::view(&source.needs()[0], view).unwrap();
        let source = source.continue_catalog(vec![first].into()).unwrap();
        let [need] = source.needs() else {
            panic!("selected saved dependency")
        };
        assert_eq!(need.relation().fqn(), "ice.history.orders");
        assert!(!need.allows_local_view_shadow());
        let fact = match need
            .resolve_time_travel(&selection_reference_facts())
            .unwrap()
        {
            CatalogTimeTravelResolution::Selected(binding) => {
                CatalogRelationFact::resolved_selected(
                    need,
                    selection_table(
                        need,
                        1,
                        Some(binding.snapshot_id()),
                        arrow::datatypes::DataType::Int32,
                    ),
                    &binding,
                )
                .unwrap()
            }
            CatalogTimeTravelResolution::Rejected(fact) => *fact,
        };
        let source = source.continue_catalog(vec![fact].into()).unwrap();
        let captured = source.capture(&[]).unwrap();
        let result = crate::analyzer::analyze(
            sql_catalog![Identity],
            &query(sql),
            captured.provider(),
            "outside",
        );
        if body.contains("'backup'") {
            use crate::analysis::{QueryBody, Relation};
            use crate::planner::table::{ScanSource, SqlMvReadSelection};

            let (analyzed, _, _) = result.unwrap();
            assert_eq!(
                analyzed.output_columns[0].value_type.data_type(),
                &arrow::datatypes::DataType::Int32
            );
            let QueryBody::Select(outer) = &analyzed.body else {
                panic!("outer SELECT");
            };
            let Some(Relation::Subquery { query: view, .. }) = &outer.from else {
                panic!("expanded view");
            };
            let QueryBody::Select(inner) = &view.body else {
                panic!("view SELECT");
            };
            let Some(Relation::Scan(scan)) = &inner.from else {
                panic!("view's historical base relation");
            };
            let ScanSource::Sql(source) = &scan.table.source;
            assert_eq!(source.mv_read_selection(), SqlMvReadSelection::Tag);
        } else {
            let error = result.unwrap_err();
            assert_eq!(
                error.kind(),
                crate::analyze_error::AnalyzeErrorKind::InvalidView
            );
            let inner = error
                .source()
                .unwrap()
                .downcast_ref::<crate::analyze_error::AnalyzeError>()
                .unwrap();
            assert_eq!(
                inner.kind(),
                crate::analyze_error::AnalyzeErrorKind::InvalidArgument
            );
            assert_eq!(error.stored_view_definition_source(), Some(body));
        }
    }
}

#[test]
fn reused_selection_refusal_keeps_the_current_saved_body_coordinates() {
    use std::error::Error;
    let sql = "SELECT v0.x FROM v0 JOIN ice.history.orders FOR VERSION AS OF 'missing' z ON 1=1";
    let body = "SELECT x FROM orders FOR VERSION AS OF 'missing'";
    let source = SqlCapturedCatalogPreparation::try_new(
        query(sql),
        Some("caller"),
        "outside",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(source.needs().len(), 2);
    let mut view = definition(&source.needs()[0], body);
    Arc::make_mut(&mut view).default_catalog = "ice".into();
    Arc::make_mut(&mut view).default_database = "history".into();
    let first = CatalogRelationFact::view(&source.needs()[0], view).unwrap();
    let CatalogTimeTravelResolution::Rejected(refusal) = source.needs()[1]
        .resolve_time_travel(&selection_reference_facts())
        .unwrap()
    else {
        panic!("missing ref")
    };
    let current = refusal.selection_refusal_for(&source.needs()[1]).unwrap();
    let source = source
        .continue_catalog(vec![first, current].into())
        .unwrap();
    let [saved_need] = source.needs() else {
        panic!("separate saved definition request")
    };
    assert!(saved_need.is_definition_context());
    let saved = refusal.selection_refusal_for(saved_need).unwrap();
    let source = source.continue_catalog(vec![saved].into()).unwrap();
    assert!(source.needs().is_empty());
    let captured = source.capture(&[]).unwrap();
    let error = crate::analyzer::analyze(
        sql_catalog![Value],
        &query(sql),
        captured.provider(),
        "outside",
    )
    .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::InvalidView
    );
    assert_eq!(error.stored_view_definition_source(), Some(body));
    let inner = error
        .source()
        .unwrap()
        .downcast_ref::<crate::analyze_error::AnalyzeError>()
        .unwrap();
    let start = body.find("'missing'").unwrap();
    assert_eq!(
        inner.span(),
        Some(novarocks_sql_parser::Span::new(
            start,
            start + "'missing'".len()
        ))
    );
}

#[test]
fn unsupported_version_consumers_never_silently_use_current_or_cte_facts() {
    struct CurrentOnly(std::cell::Cell<usize>);
    impl crate::catalog::PlannerTableProvider for CurrentOnly {
        fn resolve_table_for_analysis(
            &self,
            _: Option<&str>,
            _: &str,
            _: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            self.0.set(self.0.get() + 1);
            Err("a Current lookup must not answer an explicit version".into())
        }
    }
    let catalog = CurrentOnly(std::cell::Cell::new(0));
    for sql in [
        "SELECT x FROM orders FOR VERSION AS OF 10",
        "WITH orders AS (SELECT 1 AS x) SELECT x FROM orders FOR VERSION AS OF 10",
    ] {
        let error = crate::analyzer::analyze(sql_catalog![Identity], &query(sql), &catalog, "db")
            .unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnsupportedQueryShape
        );
    }
    assert_eq!(catalog.0.get(), 0);
    let result = SqlCapturedCatalogPreparation::try_new_with_qualifications(
        query("SELECT * FROM ice.db.\"orders$snapshots\" FOR VERSION AS OF 10"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
        crate::compiler::iceberg_metadata_qualifications_for_test("ice"),
    );
    assert!(
        matches!(result, Err(SqlCompileError::Analyze(error)) if error.kind() == crate::analyze_error::AnalyzeErrorKind::UnsupportedQueryShape)
    );
}
