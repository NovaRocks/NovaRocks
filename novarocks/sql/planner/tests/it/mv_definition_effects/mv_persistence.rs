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

//! Original MV source choices and access paths through catalog completion.

use super::{DATABASE, StoredViewCatalog, analyze_as, policy_table};
use arrow::datatypes::DataType;
use novarocks_connector_types::{ConnectorIdentity, ConnectorReadSelector, ViewExecutionMode};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogTimeTravelResolution, CheckSubject, RelationPolicyFacts,
    RelationPolicyRequest, SelectedPolicy, SqlCapturedCatalogPreparation, SqlCompileControl,
    SqlMvPolicyAnalysis, SqlMvReadPurpose, SqlMvRefreshAnalysisContext, analyze_mv_policy_input,
};
use novarocks_sql::planning::catalog::{
    SqlMvReadChoice as Choice, SqlTimeTravelNamedReferenceFacts as Named,
    SqlTimeTravelReferenceKind as Kind, SqlTimeTravelReferenceMetadataFacts as Metadata,
    SqlTimeTravelSelection, SqlTimeTravelSnapshotLogFacts as Log, SqlViewOrigin,
};
use novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts;
use novarocks_sql_testkit::{parse_query, sql_fixture_constant_policy};
use std::collections::BTreeMap;

struct Reads {
    definition: SqlMvCreatePersistenceFacts,
    policy: SqlMvPolicyAnalysis,
    selected: BTreeMap<i64, i64>,
    applied: bool,
}

/// Reuse one physical binding per table and selected snapshot, regardless of
/// which original requests resolved to it. Keep the current schema separate.
fn capture(
    sql: &str,
    head: i64,
    dev_kind: Kind,
    policies: impl Fn(&RelationPolicyRequest) -> RelationPolicyFacts,
) -> Reads {
    capture_at(sql, head, dev_kind, &[], policies)
}

fn capture_at(
    sql: &str,
    head: i64,
    dev_kind: Kind,
    cutoffs: &[i64],
    policies: impl Fn(&RelationPolicyRequest) -> RelationPolicyFacts,
) -> Reads {
    let mut cutoffs = cutoffs.iter().copied();
    let mut log = vec![Log::new(101, 1000)];
    if head == 102 {
        log.push(Log::new(102, 2000));
    }
    let metadata = Metadata::try_new(
        vec![101, 102],
        log,
        vec![
            Named::try_new("main".into(), Kind::Branch, head).unwrap(),
            Named::try_new("Dev".into(), dev_kind, head).unwrap(),
        ],
        Some(head),
    )
    .unwrap();
    let caller = ConnectorIdentity::new("alice", vec![]).unwrap();
    let subject = CheckSubject::Explicit(caller.clone());
    let mut ids = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    let mut tables = BTreeMap::new();
    let mut selected = BTreeMap::new();
    let mut step = SqlCapturedCatalogPreparation::try_new(
        *parse_query(sql),
        Some("iceberg"),
        DATABASE,
        SqlCompileControl::unbounded(),
    )
    .unwrap()
    .with_policy_subject(subject.clone());
    while !step.needs().is_empty() {
        let mut answers = Vec::new();
        for need in step.needs() {
            let evaluated;
            let need = if need.needs_timestamp() {
                evaluated = novarocks_sql::compiler::fixtures::evaluated_timestamp(
                    need.clone(),
                    cutoffs.next().expect("expected a time pointer"),
                );
                &evaluated
            } else {
                need
            };
            if let Some(request) = need.policy_request() {
                answers.push(CatalogRelationFact::policies(need, policies(request)));
                continue;
            }
            let name = need.relation().table.as_str();
            let mut answer = if matches!(name, "v" | "nested") {
                let (body, owner, uuid) = if name == "v" {
                    ("SELECT x FROM nested", "dana", [7; 16])
                } else {
                    ("SELECT amount AS x FROM orders", "etl", [8; 16])
                };
                let mut view =
                    StoredViewCatalog::new(body, FunctionValueType::new(DataType::Int64, true)).0;
                view.identity = need.relation().clone();
                view.origin = SqlViewOrigin::Iceberg {
                    uuid,
                    version_id: 1,
                };
                view.execution_mode = ViewExecutionMode::Definer {
                    owner: owner.into(),
                };
                let mut fact = CatalogRelationFact::view(need, view.into()).unwrap();
                fact.set_view_owner(ConnectorIdentity::new(owner, vec!["reports".into()]).unwrap());
                fact
            } else {
                let binding = need.version().map(|_| {
                    let CatalogTimeTravelResolution::Selected(binding) =
                        need.resolve_time_travel(&metadata).unwrap()
                    else {
                        panic!("expected known MV source selection")
                    };
                    if let SqlTimeTravelSelection::TimestampMillis(ms) = binding.selection() {
                        selected.insert(*ms, binding.snapshot_id());
                    }
                    binding
                });
                let id = binding.as_ref().map(|b| b.snapshot_id());
                let table = tables
                    .entry((name.to_owned(), id))
                    .or_insert_with(|| {
                        let selector = id.map_or(
                            ConnectorReadSelector::Current,
                            ConnectorReadSelector::SnapshotId,
                        );
                        policy_table(&mut ids, name, true, selector)
                    })
                    .clone();
                match binding {
                    Some(binding) => CatalogRelationFact::resolved_selected(need, table, &binding),
                    None => CatalogRelationFact::resolved(need, table),
                }
                .unwrap()
            };
            answer.request_read_policies(caller.clone());
            answers.push(answer);
        }
        step = step.continue_catalog(answers.into_boxed_slice()).unwrap();
    }
    assert_eq!(cutoffs.next(), None);
    let declaration = step.capture_definition().unwrap();
    let execution = step.capture(&[]).unwrap();
    let authors = installed![Numeric, Value, Aggregate];
    let definition = analyze_as(
        subject.clone(),
        authors.clone(),
        sql,
        declaration.provider(),
        SqlCompileControl::unbounded(),
    )
    .unwrap()
    .refresh_input
    .create_persistence_facts()
    .unwrap();
    let policy = analyze_mv_policy_input(SqlMvRefreshAnalysisContext {
        query: parse_query(sql),
        current_database: DATABASE.into(),
        catalog: &execution,
        functions: authors.metadata(),
        sealed_functions: authors.clone(),
        constant_policy: sql_fixture_constant_policy(),
        control: SqlCompileControl::unbounded(),
        subject,
    })
    .unwrap();
    Reads {
        definition,
        policy,
        selected,
        applied: execution.policy_applied(),
    }
}

#[test]
fn shared_binding_preserves_current_main_named_and_numeric_requests() {
    let query = "WITH unused AS (SELECT amount FROM orders FOR VERSION AS OF 'main')
        SELECT a.amount FROM orders FOR VERSION AS OF 'Dev' a
        JOIN orders FOR VERSION AS OF 101 b ON a.amount = b.amount
        JOIN orders c ON a.amount = c.amount";
    let reads = capture(query, 101, Kind::Branch, |_| Default::default());
    let facts = reads.definition.relation_occurrences();
    assert_eq!(
        facts.iter().map(|f| f.choice().clone()).collect::<Vec<_>>(),
        [
            Choice::Branch("main".into()),
            Choice::Branch("Dev".into()),
            Choice::Snapshot(101),
            Choice::Current,
        ]
    );
    assert_eq!(facts[1].binding(), facts[2].binding());
    for (index, fact) in facts.iter().enumerate() {
        assert_eq!(fact.occurrence_id().get() as usize, index);
        assert_eq!(fact.field_paths()[0].fields()[0].name(), "amount");
    }
    let bytes = |head, kind, clause: &str| {
        let sql = format!("SELECT amount FROM orders {clause}");
        capture(&sql, head, kind, |_| Default::default())
            .definition
            .relation_occurrences()[0]
            .canonical_bytes()
    };
    let dev = "FOR VERSION AS OF 'Dev'";
    let branch = bytes(101, Kind::Branch, dev);
    assert_eq!(branch, bytes(102, Kind::Branch, dev));
    assert_ne!(branch, bytes(101, Kind::Tag, dev));
    assert_ne!(branch, bytes(101, Kind::Branch, "FOR VERSION AS OF 101"));
    let main = bytes(101, Kind::Branch, "FOR VERSION AS OF 'main'");
    assert_ne!(branch, main);
    assert_ne!(main, bytes(101, Kind::Branch, ""));
}

#[test]
fn timestamps_that_initially_share_a_snapshot_can_diverge_on_the_next_analysis() {
    let sql = "SELECT a.amount FROM orders FOR TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:01.500 UTC' a
               JOIN orders FOR TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:02.500 UTC' b ON a.amount = b.amount";
    let first = capture_at(sql, 101, Kind::Branch, &[1500, 2500], |_| {
        Default::default()
    });
    let later = capture_at(sql, 102, Kind::Branch, &[1500, 2500], |_| {
        Default::default()
    });
    assert_eq!(first.selected, BTreeMap::from([(1500, 101), (2500, 101)]));
    assert_eq!(later.selected, BTreeMap::from([(1500, 101), (2500, 102)]));
    let before = first.definition.relation_occurrences();
    let after = later.definition.relation_occurrences();
    for (index, ms) in [1500, 2500].into_iter().enumerate() {
        let choice = Choice::TimestampMillis(ms);
        assert_eq!(before[index].choice(), &choice);
        assert_eq!(after[index].choice(), &choice);
        assert_eq!(
            before[index].canonical_bytes(),
            after[index].canonical_bytes()
        );
    }
    let changed = capture_at(
        &sql.replace("01.500", "01.900"),
        101,
        Kind::Branch,
        &[1900, 2500],
        |_| Default::default(),
    );
    assert_ne!(
        changed.definition.relation_occurrences()[0].canonical_bytes(),
        before[0].canonical_bytes()
    );
}

#[test]
fn delegated_masks_follow_referenced_columns_in_each_repeated_view_path() {
    let sql = "SELECT a.x FROM v a JOIN v b ON a.x = b.x";
    for (column, blocks) in [("amount", true), ("region", false)] {
        let reads = capture(sql, 101, Kind::Branch, |request| {
            let mut answer = RelationPolicyFacts::default();
            if request.relation.table == "orders" {
                assert!(request.context.delegated);
                answer.matched_masks.insert(column.into());
            }
            answer
        });
        assert!(!reads.applied);
        let [a, b] = reads.definition.relation_occurrences() else {
            panic!("expected both leaves")
        };
        assert_eq!(a.binding(), b.binding());
        assert_eq!(a.view_path(), [0, 1]);
        assert_eq!(b.view_path(), [2, 3]);
        assert_eq!(
            reads
                .definition
                .view_dependencies()
                .iter()
                .map(|view| view.identity().table.as_str())
                .collect::<Vec<_>>(),
            ["v", "nested", "v", "nested"]
        );
        let report = reads.policy;
        let owner = ConnectorIdentity::new("etl", vec!["reports".into()]).unwrap();
        for (offset, path) in [(0, a.view_path()), (3, b.view_path())] {
            let entries = &report.occurrences[offset..offset + 3];
            assert_eq!(entries[0].catalog_subject, CheckSubject::Statement);
            assert_eq!(entries[1].catalog_subject, entries[0].definition_subject);
            assert_eq!(
                entries[2].catalog_subject,
                CheckSubject::Explicit(owner.clone())
            );
            assert_eq!(entries[0].definition_view, Some(path[0]));
            assert_eq!(entries[1].definition_view, Some(path[1]));
            assert_eq!(entries[1].parent_view, Some(offset));
            assert_eq!(entries[2].parent_view, Some(offset + 1));
            let leaf = &report.access[offset + 2];
            assert!(leaf.relation().unwrap().columns.contains("amount"));
            assert!(leaf.context.delegated);
            assert_eq!(leaf.context.subject, CheckSubject::Explicit(owner.clone()));
            assert_eq!(entries[2].prevents_substitution(), blocks);
            assert_eq!(entries[2].matched_masks.contains(column), blocks);
            assert!(!entries[2].column_mask);
        }
        assert!(report.bindings.is_empty());
    }
}

#[test]
fn shared_policy_scan_keeps_row_filter_and_mask_requests_separate() {
    let selection = |sql: &str| SelectedPolicy {
        sql: sql.into(),
        subject: None,
    };
    let reads = capture("SELECT amount FROM orders", 101, Kind::Tag, |request| {
        let mut answer = RelationPolicyFacts::default();
        if request.relation.table == "orders" {
            answer.matched_masks.insert("amount".into());
            answer.filters.push(selection(
                "EXISTS (SELECT 1 FROM permitted FOR VERSION AS OF 'Dev')",
            ));
            answer.masks.insert(
                "amount".into(),
                selection("(SELECT amount FROM permitted FOR VERSION AS OF 101)"),
            );
        }
        answer
    });
    let report = reads.policy;
    assert!(!report.unversioned);
    assert_eq!(report.occurrences.len(), report.access.len());
    let protected = &report.occurrences[0];
    assert!(protected.row_filter && protected.column_mask);
    assert_eq!(protected.purpose, SqlMvReadPurpose::Definition);
    // Policy analysis can visit the same subquery again while rewriting it.
    // Every visit must agree on the binding and preserve its own request.
    let mut binding = None;
    let mut row_filter = false;
    let mut mask = false;
    for read in &report.occurrences[1..] {
        let Some(source) = &read.source else { continue };
        assert_eq!(*binding.get_or_insert(source.binding), source.binding);
        match &read.purpose {
            SqlMvReadPurpose::RowFilter { input: 0 } => {
                assert_eq!(source.choice, Choice::Tag("Dev".into()));
                row_filter = true;
            }
            SqlMvReadPurpose::ColumnMask { input: 0, column } if column == "amount" => {
                assert_eq!(source.choice, Choice::Snapshot(101));
                mask = true;
            }
            other => panic!("unexpected scan {source:?} for {other:?}"),
        }
    }
    assert!(row_filter && mask);
}
