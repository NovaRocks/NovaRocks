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

//! Private metadata parsing and the bound loader retain each step's controls and ordinals.

mod corpus;
mod directives;

use super::{
    QueryMeta, TrinoErrorExpectation, merge_meta, parse_meta, validate_trino_error_expectation,
};
use regex::Regex;

fn meta_re() -> Regex {
    // Match the metadata pattern supplied by the suite runner.
    Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap()
}

#[test]
fn view_fixture_directives_parse_bound_targets_and_statements_with_multiple_fixtures() {
    use super::{
        IcebergViewFixtureAssertion, IcebergViewFixtureDirective, IcebergViewFixtureEndpoint,
        IcebergViewFixtureSample, IcebergViewFixtureTarget,
    };

    let re = meta_re();
    let target = IcebergViewFixtureTarget {
        catalog: Some("lake".into()),
        namespace: "case_ns".into(),
        view: "v".into(),
    };
    let meta = parse_meta(
        &[
            "-- @iceberg_view_fixture=rest-mv:lake.case_ns.v:spark-mv:storage".into(),
            "-- @iceberg_view_fixture_unchanged=lake.case_ns.v".into(),
        ],
        &re,
    )
    .unwrap();
    assert_eq!(
        meta.iceberg_view_fixture,
        Some(IcebergViewFixtureDirective {
            endpoint: IcebergViewFixtureEndpoint::RestMv,
            target: target.clone(),
            sample: IcebergViewFixtureSample::SparkMv,
            storage_table: Some("storage".into()),
        })
    );
    assert_eq!(
        meta.iceberg_view_fixture_unchanged,
        Some(IcebergViewFixtureAssertion::Named(target))
    );
    let meta = parse_meta(
        &[
            "-- @iceberg_view_fixture=rest:case_ns.v:trino-mv".into(),
            "-- @iceberg_view_fixture_unchanged".into(),
        ],
        &re,
    )
    .unwrap();
    let fixture = meta.iceberg_view_fixture.unwrap();
    assert_eq!(fixture.endpoint, IcebergViewFixtureEndpoint::Rest);
    assert!(fixture.target.catalog.is_none());
    assert!(fixture.storage_table.is_none());
    assert_eq!(
        meta.iceberg_view_fixture_unchanged,
        Some(IcebergViewFixtureAssertion::InstalledOnStepOrOnlyFixture)
    );
}

#[test]
fn view_fixture_rejects_unrecognized_parameters_and_duplicate_directives() {
    let re = meta_re();
    for invalid in [
        "-- @iceberg_view_fixture",
        "-- @iceberg_view_fixture=",
        "-- @iceberg_view_fixture=other:n.v:trino-mv",
        "-- @iceberg_view_fixture=rest:other.namespace/schema.v:trino-mv",
        "-- @iceberg_view_fixture=rest:n.v:../trino-mv",
        "-- @iceberg_view_fixture=rest:n.v:trino-mv:s.extra",
        "-- @iceberg_view_fixture=rest:n.v:trino-mv:",
        "-- @iceberg_view_fixture=rest:n.v:trino-mv:s:extra",
        "-- @iceberg_view_fixture_unchanged=",
        "-- @iceberg_view_fixture_unchanged=lake.schema.*",
    ] {
        assert!(parse_meta(&[invalid.into()], &re).is_err(), "{invalid}");
    }
    let assertion = "-- @iceberg_view_fixture_unchanged".to_string();
    assert!(parse_meta(&[assertion.clone(), assertion], &re).is_err());
}

#[test]
fn view_fixture_definition_preserves_placeholder_names_without_authorizing_them() {
    use super::{MetadataNameBinding, parse_meta_with_name_binding};

    let line =
        "-- @iceberg_view_fixture=rest-mv:lake_${suite_uuid0}.ns_${uuid0}.v:trino-mv:${table.name}";
    let re = meta_re();
    assert!(parse_meta(&[line.into()], &re).is_err());
    let meta = parse_meta_with_name_binding(
        &[line.into()],
        &re,
        &[],
        MetadataNameBinding::LiteralDefinition,
        None,
    )
    .unwrap();
    let fixture = meta.iceberg_view_fixture.unwrap();
    assert_eq!(
        fixture.target.catalog.as_deref(),
        Some("lake_${suite_uuid0}")
    );
    assert_eq!(fixture.target.namespace, "ns_${uuid0}");
    assert_eq!(fixture.storage_table.as_deref(), Some("${table.name}"));
}

#[test]
fn update_count_expectation_parses_and_validates_one_statement() {
    use super::{UpdateCountExpectation, validate_update_count_expectation};

    let re = meta_re();
    for (text, expected) in [
        ("42", UpdateCountExpectation::Counted(42)),
        ("0", UpdateCountExpectation::Counted(0)),
        ("NULL", UpdateCountExpectation::NoCount),
    ] {
        let meta = parse_meta(&[format!("-- @expect_update_count={text}")], &re).unwrap();
        assert_eq!(meta.expect_update_count, Some(expected));
        assert_eq!(
            merge_meta(&meta, &QueryMeta::default()).expect_update_count,
            Some(expected)
        );
        validate_update_count_expectation(
            &meta,
            Some("DELETE FROM t WHERE k = ';'; -- trailing comment"),
        )
        .unwrap();
        for sql in [
            "",
            "-- comment only",
            "shell: exit 0",
            "DELETE FROM t; DELETE FROM t",
        ] {
            assert!(
                validate_update_count_expectation(&meta, Some(sql)).is_err(),
                "{sql}"
            );
        }
    }
    for text in ["", "-1", "+2", "1.0", "18446744073709551616", "none"] {
        assert!(
            parse_meta(&[format!("-- @expect_update_count={text}")], &re).is_err(),
            "{text}"
        );
    }
    assert!(parse_meta(&["-- @expect_update_count".into()], &re).is_err());
    assert!(
        parse_meta(
            &[
                "-- @expect_update_count=0".into(),
                "-- @expect_error=denied".into()
            ],
            &re
        )
        .is_err()
    );
    assert!(
        parse_meta(
            &[
                "-- @expect_update_count=0".into(),
                "-- @expect_update_count=NULL".into()
            ],
            &re
        )
        .is_err()
    );
}

#[test]
fn statement_stats_parses_scoped_fields_and_preserves_predicate_order() {
    use crate::statement_stats_directive::{
        StatementStatsComparison, StatementStatsExpected, StatementStatsPredicate,
        StatementStatsScope,
    };

    let meta = parse_meta(
        &[
            "-- @statement_stats= nodes = 0, physicalWrittenBytes >= 2, scheduled = false ".into(),
            "-- @statement_stage_exists=failedTasks = 0, done = true, processedRows > 1".into(),
        ],
        &meta_re(),
    )
    .unwrap();
    let [query, stage] = meta.statement_stats.as_slice() else {
        panic!("expected both directives")
    };
    assert_eq!(query.scope, StatementStatsScope::Query);
    assert_eq!(stage.scope, StatementStatsScope::Stage);
    assert_eq!(
        query.predicates,
        [
            StatementStatsPredicate {
                field: "nodes",
                expected: StatementStatsExpected::Integer(StatementStatsComparison::Equal, 0),
            },
            StatementStatsPredicate {
                field: "physicalWrittenBytes",
                expected: StatementStatsExpected::Integer(StatementStatsComparison::AtLeast, 2),
            },
            StatementStatsPredicate {
                field: "scheduled",
                expected: StatementStatsExpected::Boolean(false),
            },
        ]
    );
    assert_eq!(
        stage.predicates,
        [
            StatementStatsPredicate {
                field: "failedTasks",
                expected: StatementStatsExpected::Integer(StatementStatsComparison::Equal, 0),
            },
            StatementStatsPredicate {
                field: "done",
                expected: StatementStatsExpected::Boolean(true),
            },
            StatementStatsPredicate {
                field: "processedRows",
                expected: StatementStatsExpected::Integer(StatementStatsComparison::GreaterThan, 1),
            },
        ]
    );
    let shared_fields = "nodes>=1,totalSplits=0,queuedSplits=0,runningSplits=0,completedSplits=0,\
                         processedRows=0,processedBytes=0,physicalInputBytes=0";
    parse_meta(
        &[
            format!("-- @statement_stats={shared_fields},internalNetworkInputBytes=0"),
            format!("-- @statement_stage_exists={shared_fields}"),
        ],
        &meta_re(),
    )
    .unwrap();
}

#[test]
fn statement_stats_rejects_malformed_and_cross_scope_predicates() {
    let too_many_nodes = format!("-- @statement_stage_exists=nodes>{}", usize::MAX);
    for line in [
        "-- @statement_stats",
        "-- @statement_stats nodes=1",
        "-- @statement_stats= ",
        "-- @statement_stage_exists=",
        "-- @statement_stats=nodes=0,",
        "-- @statement_stats=nodes=0,,scheduled=false",
        "-- @statement_stats=Nodes=0",
        "-- @statement_stats=state=0",
        "-- @statement_stats=failedTasks=0",
        "-- @statement_stage_exists=physicalWrittenBytes=0",
        "-- @statement_stage_exists=internalNetworkInputBytes=0",
        "-- @statement_stage_exists=scheduled=true",
        "-- @statement_stats=done=true",
        "-- @statement_stats=nodes<=2",
        "-- @statement_stats=nodes<2",
        "-- @statement_stats=nodes==2",
        "-- @statement_stats=nodes=-1",
        "-- @statement_stats=nodes=+1",
        "-- @statement_stats=nodes=1.0",
        "-- @statement_stats=nodes=1e1",
        "-- @statement_stats=nodes=true",
        "-- @statement_stats=processedBytes=18446744073709551616",
        "-- @statement_stats=scheduled>=true",
        "-- @statement_stats=scheduled=False",
        "-- @statement_stage_exists=done=1",
        &too_many_nodes,
    ] {
        assert!(parse_meta(&[line.into()], &meta_re()).is_err(), "{line}");
    }
}

#[test]
fn statement_stats_definition_and_bound_loader_validate_the_same_single_step() {
    use super::{extract_case_source_definition, load_sql_case_from_source};
    use std::path::Path;

    let re = meta_re();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let variables = crate::fixture_context::test_variables(&["stats_case"]);
    let path = Path::new("stats_case.sql");
    let load = |source: &str| load_sql_case_from_source(path, source, &re, &marker, &variables);
    let definition = |source: &str| extract_case_source_definition(source, &re, &marker);

    let raw = "-- @statement_stats=nodes>=1\n\
               -- query 1\n\
               -- @statement_stage_exists=processedRows>0\n\
               -- @statement_stats=nodes>=1\n\
               SELECT ';' FROM ${case_db}.test; -- comment ;\n\
               -- query 2\n\
               -- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,1\n\
               SELECT #;\n";
    let listed = definition(raw).unwrap();
    let bound = load(raw).unwrap().unwrap();
    assert_eq!(listed.steps.len(), 2);
    for (listed, loaded) in listed.steps.iter().zip(bound.steps.iter()) {
        assert_eq!(listed.meta.statement_stats, loaded.meta.statement_stats);
    }
    let directives = &listed.steps[0].meta.statement_stats;
    assert_eq!(
        directives
            .iter()
            .map(|directive| (directive.scope.directive_name(), directive.source_line))
            .collect::<Vec<_>>(),
        [
            ("statement_stats", Some(1)),
            ("statement_stage_exists", Some(3)),
            ("statement_stats", Some(4)),
        ]
    );
    assert_eq!(listed.steps[1].meta.statement_stats.len(), 1);
    let unmarked = "-- @statement_stats=nodes=0\n\n-- @statement_stats=nodes=0\nSELECT 1;";
    assert_eq!(
        definition(unmarked).unwrap().steps[0]
            .meta
            .statement_stats
            .len(),
        2
    );
    assert_eq!(
        load(unmarked).unwrap().unwrap().steps[0]
            .meta
            .statement_stats
            .len(),
        2
    );

    for (source, reason) in [
        (
            "-- @statement_stats=nodes=0\nSELECT 1; SELECT 2;",
            "exactly one executable SQL statement",
        ),
        (
            "-- @statement_stage_exists=nodes=1\nshell: exit 0",
            "requires a SQL statement",
        ),
        (
            "-- @statement_stats=nodes=0\n-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR,2\nSELECT 1;",
            "select exactly one statement",
        ),
        (
            "-- @statement_stats=\nSELECT 1;",
            "empty statement statistics predicate",
        ),
        (
            "-- @statement_stats=nodes=0",
            "exactly one executable SQL statement",
        ),
    ] {
        let source = format!("-- query 1\nSELECT 1;\n-- query 2\n{source}");
        let listed = format!("{:#}", definition(&source).unwrap_err());
        let prepared = format!("{:#}", load(&source).unwrap_err());
        for message in [&listed, &prepared] {
            assert!(message.contains("query 2"), "{message}");
            assert!(message.contains(reason), "{message}");
        }
        assert!(prepared.contains("stats_case.sql"), "{prepared}");
    }
}

/// Observes the private merge and validation of Trino error metadata and statement counts.
#[test]
fn trino_error_expectation_checks_protocol_fields_and_optional_ordinal() {
    let re = meta_re();
    let meta = parse_meta(
        &["-- @expect_trino_error= MISSING_COLUMN_NAME , USER_ERROR ".into()],
        &re,
    )
    .unwrap();
    assert_eq!(
        meta.expect_trino_error,
        Some(TrinoErrorExpectation {
            name: "MISSING_COLUMN_NAME".into(),
            error_type: "USER_ERROR".into(),
            statement_ordinal: None,
        })
    );
    for value in [
        "",
        "MISSING_COLUMN_NAME",
        ",USER_ERROR",
        "MISSING_COLUMN_NAME,",
        "A,B,C",
        "A,B,0",
        "A,B,2,3",
    ] {
        assert!(
            parse_meta(&[format!("-- @expect_trino_error={value}")], &re).is_err(),
            "{value}"
        );
    }
    assert!(parse_meta(&["-- @expect_trino_error".into()], &re).is_err());
    let legacy = QueryMeta {
        expect_error: Some("marker".into()),
        ..Default::default()
    };
    validate_trino_error_expectation(&merge_meta(&legacy, &meta), Some("SELECT x")).unwrap();
    let competing_code = QueryMeta {
        expect_error_code: Some("OTHER".into()),
        ..Default::default()
    };
    assert!(
        validate_trino_error_expectation(&merge_meta(&competing_code, &meta), Some("SELECT x"))
            .is_err()
    );
    let valid = [
        "SELECT ';'",
        "-- leading comment\nSELECT absent; -- trailing",
        "INVALID SQL",
    ];
    for sql in valid {
        validate_trino_error_expectation(&meta, Some(sql)).unwrap();
    }
    for sql in [
        "",
        "-- comment only",
        "SELECT 1; SELECT 2",
        "shell: echo marker",
    ] {
        assert!(
            validate_trino_error_expectation(&meta, Some(sql)).is_err(),
            "{sql}"
        );
    }
    assert!(meta.has_error_expectation());

    let indexed = parse_meta(
        &["-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,2".into()],
        &re,
    )
    .unwrap();
    validate_trino_error_expectation(&indexed, Some("USE fixture; SELECT idSELECT id")).unwrap();
    for sql in ["SELECT 1", "USE fixture; SELECT idSELECT id; SELECT 3"] {
        assert!(validate_trino_error_expectation(&indexed, Some(sql)).is_err());
    }
    assert!(validate_trino_error_expectation(&merge_meta(&legacy, &indexed), None).is_err());
    assert!(
        validate_trino_error_expectation(&merge_meta(&competing_code, &indexed), None).is_err()
    );
}

#[test]
fn statement_detail_validates_single_statement_and_preserves_source_order() {
    use super::{extract_case_source_definition, load_sql_case_from_source};
    use crate::statement_detail_directive::{Comparison, Node, Reduction, Scope};
    use std::path::Path;

    let re = meta_re();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let variables = crate::fixture_context::test_variables(&["detail_case"]);
    let meta = "-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0";
    let source = format!(
        "{meta}\n-- query 1\n\
         -- @statement_detail= scope=output, node=scan, relation=ice.db.scan, metric=outputPositions, distinctBe>1\n\
         {meta}\nSELECT ';' FROM ${{case_db}}.test; -- comment ;"
    );
    let definition = extract_case_source_definition(&source, &re, &marker).unwrap();
    let loaded = load_sql_case_from_source(
        Path::new("detail_case.sql"),
        &source,
        &re,
        &marker,
        &variables,
    )
    .unwrap()
    .unwrap();
    let directives = &definition.steps[0].meta.statement_detail;
    assert_eq!(directives, &loaded.steps[0].meta.statement_detail);
    assert_eq!(
        directives
            .iter()
            .map(|directive| directive.source_line)
            .collect::<Vec<_>>(),
        [Some(1), Some(3), Some(4)]
    );
    let distinct = &directives[1];
    assert_eq!(distinct.scope, Scope::Output);
    assert_eq!(distinct.node, Node::Scan);
    assert_eq!(distinct.relation.as_deref(), Some("ice.db.scan"));
    assert_eq!(distinct.metric, "outputPositions");
    assert_eq!(distinct.reduction, Reduction::DistinctBe);
    assert_eq!(distinct.comparison, Comparison::Greater);
    assert_eq!(distinct.minimum_backends(), Some(2));
    for sql in [
        "SELECT 1; SELECT 2;",
        "shell: exit 0",
        "-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR,2\nSELECT 1;",
    ] {
        let source = format!("{meta}\n{sql}");
        assert!(
            extract_case_source_definition(&source, &re, &marker).is_err(),
            "{sql}"
        );
        assert!(
            load_sql_case_from_source(
                Path::new("detail_case.sql"),
                &source,
                &re,
                &marker,
                &variables
            )
            .is_err(),
            "{sql}"
        );
    }
}

#[test]
fn statement_detail_rejects_unsupported_or_ambiguous_directives() {
    for line in [
        "-- @statement_detail",
        "-- @statement_detail= ",
        "-- @statement_detail=scope=input,node=scan,metric=readerOpens,sum=0",
        "-- @statement_detail=scope=all,node=join,metric=readerOpens,sum=0",
        "-- @statement_detail=scope=all,node=scan,metric=,sum=0",
        "-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=-1",
        "-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum==1",
        "-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum<=1",
        "-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0,distinctBe=0",
        "-- @statement_detail=scope=all,node=scan,metric=readerOpens,distinctBe>18446744073709551615",
        "-- @statement_detail=scope=all,node=scan,relation=table,metric=readerOpens,sum=0",
        "-- @statement_detail=scope=all,node=multicastSink,relation=ice.db.table,metric=readerOpens,sum=0",
    ] {
        assert!(parse_meta(&[line.into()], &meta_re()).is_err(), "{line}");
    }
}
