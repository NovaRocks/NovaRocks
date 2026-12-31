// SPDX-License-Identifier: Apache-2.0

use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogLookupTarget, CatalogRelationFact, CatalogRelationNeed, ConnectorReadFact,
    ConnectorReadNeed, OptimizerWorkerCount, RelationPolicyFacts, RootDistributionRequirement,
    ScanFilterDecision, SelectedPolicy, SqlAnalyzedQuery, SqlCompileControl, SqlCompileError,
    SqlDmlCatalogPreparation, SqlInsertPolicy, SqlOptimizeRequest, SqlSessionContext,
    SqlStatementInput, SqlWriteAssignmentSite, SqlWriteAssignments, test_query,
};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use crate::planning::dml::{
    DmlStatisticsEvidence, DmlStatisticsSnapshot, InsertIo, begin_insert_io,
};
use crate::system_table::{SystemTableBinding, SystemTableColumn, SystemTableDeclaration};
use arrow::datatypes::DataType;
use novarocks_physical_plan::{PipelineDopDomain, PipelineDopRequest};
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;

fn fact(
    need: &CatalogRelationNeed,
    evidence: &mut Vec<DmlStatisticsEvidence>,
) -> CatalogRelationFact {
    if need.policy_request().is_some() {
        return CatalogRelationFact::policies(need, Default::default());
    }
    let name = need.relation();
    if need.target() == CatalogLookupTarget::SystemTable {
        let declaration = SystemTableDeclaration {
            binding: SystemTableBinding::System,
            schema: name.namespace.clone(),
            table: name.table.clone(),
            columns: Arc::from([SystemTableColumn {
                name: "id".into(),
                value_type: FunctionValueType::new(DataType::Int64, true),
                hidden: false,
            }]),
            key_columns: Arc::from([]),
        };
        return CatalogRelationFact::system_table(need, Ok(Arc::new(declaration))).unwrap();
    }
    let binding = crate::binding::SqlTableBindingId::new_for_test(1 + need.id().get());
    evidence.push(DmlStatisticsEvidence::Missing {
        binding,
        label: format!("{}.{}.{}", name.catalog, name.namespace, name.table),
        reason: "fixture has no row statistics".into(),
    });
    let table = TableDef {
        name: name.table.clone(),
        columns: vec![super::column("id")],
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            binding,
            SqlTableIdentity::try_new(
                name.catalog.clone(),
                name.namespace.clone(),
                name.table.clone(),
            )
            .unwrap(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        )),
    };
    let table = ResolvedAnalyzerTable::from_planner(Some(&name.catalog), &name.namespace, table);
    CatalogRelationFact::resolved(need, table).unwrap()
}

fn analyze(
    sql: &str,
    filter: Option<&str>,
) -> (SqlAnalyzedQuery, DmlStatisticsSnapshot, SqlSessionContext) {
    let control = SqlCompileControl::unbounded();
    let session = SqlSessionContext {
        current_catalog: Some("lakehouse".into()),
        current_database: "src".into(),
        optimizer_settings: Default::default(),
        sql_semantics: Default::default(),
    };
    let site = SqlWriteAssignmentSite::try_new(
        0,
        FunctionValueType::new(DataType::Int64, true),
        None,
        &control,
    )
    .unwrap();
    let mut assignments = SqlWriteAssignments::try_new(Box::new([site]), &control).unwrap();
    assignments.mark_insert_source();
    if let Some(filter) = filter {
        assignments.set_insert_policy(Arc::new(SqlInsertPolicy {
            relation: novarocks_catalog_types::naming::TableIdentity::new(
                "lakehouse",
                "dst",
                "orders",
            ),
            caller: novarocks_access_control::AccessSubject::new("alice", vec![]).unwrap(),
            columns: vec!["id".into()],
            hidden: vec![],
            branch: None,
            facts: RelationPolicyFacts {
                filters: vec![SelectedPolicy {
                    sql: filter.into(),
                    subject: None,
                }],
                ..Default::default()
            },
        }));
    }
    let mut step = SqlDmlCatalogPreparation::try_new(
        SqlStatementInput::parsed_query(test_query(sql)),
        session.clone(),
        control.clone(),
        RootDistributionRequirement::Any,
    )
    .unwrap()
    .with_write_assignments(Arc::new(assignments))
    .unwrap();
    let mut evidence = Vec::new();
    while !step.needs().is_empty() {
        let facts = step
            .needs()
            .iter()
            .map(|need| fact(need, &mut evidence))
            .collect();
        step = step.continue_catalog(facts).unwrap();
    }
    let installation = installation![Collection, Value, System, Numeric, Aggregate];
    let analyzed = step
        .analyze(
            &[],
            installation.metadata(),
            installation.clone(),
            crate::constant::test_constant_policy(),
        )
        .unwrap();
    (
        analyzed,
        DmlStatisticsSnapshot::from_evidence(evidence),
        session,
    )
}

fn prepare(sql: &str, filter: Option<&str>) -> (InsertIo, Box<[ConnectorReadNeed]>) {
    let (analyzed, statistics, session) = analyze(sql, filter);
    begin_insert_io(
        SqlOptimizeRequest::new(
            analyzed,
            &statistics,
            OptimizerWorkerCount::UNKNOWN,
            SqlCompileControl::unbounded(),
        ),
        &session.optimizer_settings,
        PipelineDopRequest {
            requested: 2,
            domain: PipelineDopDomain {
                min: 1,
                max: 2,
                requires_power_of_two: false,
            },
        },
    )
    .unwrap()
}

fn negotiate(needs: &[ConnectorReadNeed]) -> Vec<ConnectorReadFact> {
    needs
        .iter()
        .map(|need| {
            let contract = crate::fixtures::projected_read_contract(
                need,
                ScanFilterDecision::Exact,
                Box::default(),
            );
            ConnectorReadFact::negotiated(need, contract).unwrap()
        })
        .collect()
}

#[test]
fn a_policy_on_the_insert_target_alone_marks_the_optimized_statement() {
    for (filter, expected) in [(None, false), (Some("id < 19"), true)] {
        let (analyzed, statistics, _) = analyze("SELECT id FROM orders", filter);
        let optimized = crate::compiler::SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &statistics,
            OptimizerWorkerCount::UNKNOWN,
            SqlCompileControl::unbounded(),
        ))
        .unwrap()
        .into_optimized_output()
        .unwrap();
        assert_eq!(optimized.policy_applied, expected);
    }
}

#[test]
fn policy_only_domains_are_not_public_even_after_exact_read_negotiation() {
    for policy in [
        "id IN (SELECT id FROM lakehouse.dst.permitted WHERE id = 19)",
        "id IN (SELECT id FROM lakehouse.dst.permitted WHERE id < 19)",
    ] {
        // Both point and range constraints belong to the target policy.
        let (source, needs) = prepare("VALUES (1)", Some(policy));
        assert!(!needs.is_empty());
        for need in &needs {
            assert_eq!(need.relation().relation().table, "permitted");
        }
        let error = source
            .finish(negotiate(&needs), &SqlCompileControl::unbounded())
            .unwrap_err();
        assert!(
            matches!(error, SqlCompileError::Analyze(ref reason)
                if reason.kind()==crate::analyze_error::AnalyzeErrorKind::PermissionDenied),
            "{error:?}"
        );
    }
}

#[test]
fn only_reachable_source_scans_contribute_inputs_to_insert_io() {
    for (sql, filter, input) in [
        ("VALUES (1)", None, None),
        (
            "SELECT id FROM orders",
            None,
            Some(("lakehouse", "src", "orders")),
        ),
        (
            "SELECT id FROM dst.orders",
            None,
            Some(("lakehouse", "dst", "orders")),
        ),
        (
            "SELECT id FROM system.runtime.fixture",
            None,
            Some(("system", "runtime", "fixture")),
        ),
        (
            "VALUES (1)",
            Some("id IN (SELECT id FROM lakehouse.dst.permitted)"),
            Some(("lakehouse", "dst", "permitted")),
        ),
        (
            "VALUES (1)",
            Some("EXISTS (SELECT id FROM lakehouse.dst.permitted)"),
            Some(("lakehouse", "dst", "permitted")),
        ),
        // The check is a column that no query names, and it still runs.
        (
            "VALUES (1)",
            Some("id <= (SELECT max(id) FROM lakehouse.dst.permitted)"),
            Some(("lakehouse", "dst", "permitted")),
        ),
        (
            "VALUES (1)",
            Some("id > ALL (SELECT id FROM lakehouse.dst.permitted)"),
            Some(("lakehouse", "dst", "permitted")),
        ),
        (
            "SELECT id FROM (SELECT 1 AS id, (SELECT id FROM orders) AS unread) q",
            None,
            None,
        ),
    ] {
        let (source, needs) = prepare(sql, filter);
        // Check every occurrence before deduplication of complete IO entries.
        if let Some((catalog, schema, name)) = input.filter(|(c, ..)| *c != "system") {
            assert!(!needs.is_empty(), "{sql} {filter:?}");
            for need in &needs {
                let relation = need.relation().relation();
                assert_eq!(
                    (
                        relation.catalog.as_str(),
                        relation.namespace.as_str(),
                        relation.table.as_str()
                    ),
                    (catalog, schema, name)
                );
            }
        } else {
            assert!(needs.is_empty(), "{sql} {filter:?}");
        }
        let facts = negotiate(&needs);
        let control = SqlCompileControl::unbounded();
        let io = source
            .finish(facts, &control)
            .unwrap()
            .with_output("lakehouse", "dst", "orders");
        let doc: serde_json::Value = serde_json::from_str(&io.encode(&control).unwrap()).unwrap();
        let table = |catalog, schema, table| {
            serde_json::json!({
                "catalog": catalog, "schemaTable": { "schema": schema, "table": table }
            })
        };
        assert_eq!(doc["outputTable"], table("lakehouse", "dst", "orders"));
        assert_eq!(doc["estimate"]["outputRowCount"], "NaN");
        let inputs = doc["inputTableColumnInfos"].as_array().unwrap();
        if let Some((catalog, schema, name)) = input {
            assert!(!inputs.is_empty());
            for (i, entry) in inputs.iter().enumerate() {
                assert_eq!(entry["table"], table(catalog, schema, name));
                assert!(!inputs[..i].contains(entry), "duplicate IO entry: {entry}");
            }
        } else {
            assert!(inputs.is_empty());
        }
    }
}

#[test]
fn missing_negotiated_read_never_becomes_a_constant_source() {
    let (source, needs) = prepare("SELECT id FROM orders", None);
    assert_eq!(needs.len(), 1);
    assert!(matches!(
        source.finish(vec![], &SqlCompileControl::unbounded()),
        Err(SqlCompileError::Compilation(_))
    ));
}
