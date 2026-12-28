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

use novarocks_sql_test_library::golden::Block;
use novarocks_sql_test_library::golden::comparison::{
    CellDifference, Comparison, CountDifference, Difference, OrderBasis, Pairing, Relation, Rules,
    compare_relations, has_top_level_order,
};
use novarocks_sql_test_library::golden::execution::{
    BlockContentDifference, BlocksDifference, blocks_from_results, compare_result_blocks,
    shell_block,
};
use novarocks_sql_test_library::golden::parse_type;
use novarocks_test_trino_client::{Column, StatementResult, TrinoValue as V};

const UNORDERED: Rules = Rules {
    ordered: false,
    order_basis: OrderBasis::None,
    epsilon: None,
};
const ORDERED: Rules = Rules {
    ordered: true,
    order_basis: OrderBasis::Explicit,
    epsilon: None,
};

fn typed(columns: &[(&str, &str)], rows: &[&[&str]]) -> Block {
    Block::Typed {
        types: columns.iter().map(|(_, ty)| ty.to_string()).collect(),
        names: columns.iter().map(|(name, _)| name.to_string()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|cell| cell.to_string()).collect())
            .collect(),
    }
}

fn relation(columns: &[(&str, &str)], rows: &[&[&str]]) -> Relation {
    Relation::from_block(&typed(columns, rows)).unwrap()
}

/// One column named `v`.
fn values(ty: &str, cells: &[&str]) -> Relation {
    let rows = cells.iter().map(std::slice::from_ref).collect::<Vec<_>>();
    relation(&[("v", ty)], &rows)
}

fn same(ty: &str, expected: &str, actual: &str) -> bool {
    same_within(ty, expected, actual, None)
}

fn same_within(ty: &str, expected: &str, actual: &str, epsilon: Option<f64>) -> bool {
    let (expected, actual) = (values(ty, &[expected]), values(ty, &[actual]));
    let verdicts = [UNORDERED, ORDERED]
        .map(|rules| compare_relations(&expected, &actual, &Rules { epsilon, ..rules }).is_equal());
    assert_eq!(verdicts[0], verdicts[1], "one row has only one order");
    verdicts[0]
}

fn difference(expected: &Relation, actual: &Relation, rules: &Rules) -> Difference {
    compare_relations(expected, actual, rules)
        .difference
        .expect("relations must differ")
}

fn q1(decimal: &str, rows: &[[&str; 6]; 4]) -> Relation {
    relation(
        &[
            ("l_returnflag", "varchar(1)"),
            ("l_linestatus", "varchar(1)"),
            ("avg_qty", decimal),
            ("avg_price", decimal),
            ("avg_disc", decimal),
            ("count_order", "bigint"),
        ],
        &rows.each_ref().map(|row| row.as_slice()),
    )
}

fn q1_expected() -> Relation {
    q1(
        "decimal(38,8)",
        &[
            [
                "A",
                "F",
                "25.52200585",
                "38273.12973462",
                "0.04998530",
                "1478493",
            ],
            [
                "N",
                "F",
                "25.51647192",
                "38284.46776085",
                "0.05009343",
                "38854",
            ],
            [
                "N",
                "O",
                "25.50222677",
                "38249.11798891",
                "0.04999659",
                "2920374",
            ],
            [
                "R",
                "F",
                "25.50579361",
                "38250.85462610",
                "0.05000941",
                "1478870",
            ],
        ],
    )
}

const Q1_TRINO: [[&str; 6]; 4] = [
    ["A", "F", "25.52", "38273.13", "0.05", "1478493"],
    ["N", "F", "25.52", "38284.47", "0.05", "38854"],
    ["N", "O", "25.50", "38249.12", "0.05", "2920374"],
    ["R", "F", "25.51", "38250.85", "0.05", "1478870"],
];

const Q1_DIFFERENCES: [(&str, &str, &str); 12] = [
    ("A, F", "avg_qty", "-0.00200585"),
    ("A, F", "avg_price", "0.00026538"),
    ("A, F", "avg_disc", "0.00001470"),
    ("N, F", "avg_qty", "0.00352808"),
    ("N, F", "avg_price", "0.00223915"),
    ("N, F", "avg_disc", "-0.00009343"),
    ("N, O", "avg_qty", "-0.00222677"),
    ("N, O", "avg_price", "0.00201109"),
    ("N, O", "avg_disc", "0.00000341"),
    ("R, F", "avg_qty", "0.00420639"),
    ("R, F", "avg_price", "-0.00462610"),
    ("R, F", "avg_disc", "-0.00000941"),
];

#[test]
fn q1_reports_three_types_and_twelve_exact_decimal_differences_by_group() {
    let expected = q1_expected();
    let mut shuffled = Q1_TRINO;
    shuffled.reverse();
    let actual = q1("decimal(15,2)", &shuffled);
    let found = difference(&expected, &actual, &UNORDERED);

    let types = found
        .columns
        .iter()
        .map(|column| {
            assert!(column.type_differs && !column.name_differs);
            let (expected, actual) = (
                column.expected.as_ref().unwrap(),
                column.actual.as_ref().unwrap(),
            );
            (
                column.column,
                expected.name.as_str(),
                expected.type_name.as_str(),
                actual.type_name.as_str(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        types,
        [
            (3, "avg_qty", "decimal(38,8)", "decimal(15,2)"),
            (4, "avg_price", "decimal(38,8)", "decimal(15,2)"),
            (5, "avg_disc", "decimal(38,8)", "decimal(15,2)"),
        ]
    );
    assert_eq!(
        found.pairing,
        Some(Pairing::Key(vec![
            "l_returnflag".into(),
            "l_linestatus".into()
        ]))
    );
    let cells = found
        .cells
        .iter()
        .map(|cell| {
            (
                cell.key.join(", "),
                cell.name.as_str(),
                cell.decimal_difference.as_deref().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        cells,
        Q1_DIFFERENCES.map(|(key, name, difference)| (key.to_string(), name, difference))
    );
    assert_eq!(
        found.cells[0],
        CellDifference {
            expected_row: 1,
            actual_row: 4,
            key: vec!["A".into(), "F".into()],
            column: 3,
            name: "avg_qty".into(),
            expected: "25.52200585".into(),
            actual: "25.52".into(),
            decimal_difference: Some("-0.00200585".into()),
        }
    );
    assert_eq!(found.row_count, None);
    assert!(found.missing_rows.is_empty() && found.extra_rows.is_empty());
}

#[test]
fn q1_in_order_pairs_the_same_cells_by_position() {
    let found = difference(&q1_expected(), &q1("decimal(15,2)", &Q1_TRINO), &ORDERED);
    assert_eq!(found.pairing, Some(Pairing::Position));
    assert!(!found.only_row_order_differs);
    let differences = found
        .cells
        .iter()
        .map(|cell| cell.decimal_difference.as_deref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        differences,
        Q1_DIFFERENCES.map(|(_, _, difference)| difference)
    );
}

#[test]
fn decimal_differences_carry_and_borrow_beyond_float_precision() {
    for (expected, actual, exact) in [
        (
            "99999999999999999999999999999999999999",
            "-99999999999999999999999999999999999999",
            "-199999999999999999999999999999999999998",
        ),
        (
            "10000000000000000000000000000000000000",
            "9999999999999999999999999999999999999",
            "-1",
        ),
        ("-5", "3", "8"),
        ("-5", "-3", "2"),
    ] {
        let found = difference(
            &values("decimal(38,0)", &[expected]),
            &values("decimal(38,0)", &[actual]),
            &UNORDERED,
        );
        assert_eq!(found.cells[0].decimal_difference.as_deref(), Some(exact));
    }
}

#[test]
fn a_decimal_of_another_scale_fails_by_type_without_inventing_a_cell_difference() {
    let found = difference(
        &values("decimal(10,3)", &["1.500", "2.000"]),
        &values("decimal(10,1)", &["2.0", "1.5"]),
        &UNORDERED,
    );
    assert!(found.columns[0].type_differs);
    assert!(found.cells.is_empty());
    assert!(found.missing_rows.is_empty() && found.extra_rows.is_empty());
}

#[test]
fn real_and_double_tolerate_rounding_up_to_their_relative_bound() {
    // The bounds are 1e-5 and 1e-11 of the larger magnitude.
    for (ty, expected, within, outside) in [
        ("real", "100000.0", "100001.0", "100002.0"),
        ("real", "-100000.0", "-100001.0", "-100002.0"),
        (
            "double",
            "100000000000.0",
            "100000000001.0",
            "100000000002.0",
        ),
        (
            "double",
            "1.0E-20",
            "1.000000000001E-20",
            "1.0000000001E-20",
        ),
    ] {
        let expected = float_text(ty, expected);
        assert!(same(ty, &expected, &float_text(ty, within)), "{within}");
        assert!(same(ty, &float_text(ty, within), &expected), "{within}");
        assert!(!same(ty, &expected, &float_text(ty, outside)), "{outside}");
    }
    // What REAL accepts is far outside the bound of DOUBLE.
    assert!(!same(
        "double",
        &float_text("double", "100000.0"),
        &float_text("double", "100001.0")
    ));
}

/// Canonical golden text of a number written in the test source.
fn float_text(ty: &str, text: &str) -> String {
    let value = match ty {
        "real" => V::Real(text.parse().unwrap()),
        _ => V::Double(text.parse().unwrap()),
    };
    novarocks_sql_test_library::golden::render_cell(&parse_type(ty).unwrap(), &value).unwrap()
}

#[test]
fn special_floats_match_only_their_own_kind() {
    for ty in ["real", "double"] {
        assert!(same(ty, "0.0", "-0.0"));
        assert!(same(ty, "NaN", "NaN"));
        assert!(same(ty, "Infinity", "Infinity"));
        assert!(!same(ty, "Infinity", "-Infinity"));
        assert!(!same(ty, "NaN", "0.0"));
        assert!(!same(ty, "0.0", &float_text(ty, "1e-30")));
        assert!(!same_within(ty, "Infinity", "1.0", Some(f64::MAX)));
        assert!(!same_within(ty, "NaN", "1.0", Some(f64::MAX)));
    }
}

#[test]
fn closeness_is_not_transitive_and_each_comparison_uses_its_own_inputs() {
    let [a, b, c] = ["100000.0", "100000.75", "100001.5"];
    assert!(same("real", a, b));
    assert!(same("real", b, c));
    assert!(!same("real", a, c));
    // Sorting by closeness could place these rows arbitrarily.
    let expected = values("real", &[c, a, b]);
    let actual = values("real", &[b, c, a]);
    assert!(compare_relations(&expected, &actual, &UNORDERED).is_equal());
    assert!(
        !compare_relations(
            &values("real", &[a, a, b]),
            &values("real", &[c, b, c]),
            &UNORDERED
        )
        .is_equal()
    );
}

#[test]
fn declared_epsilon_applies_to_finite_floats_only() {
    let wide = Some(1000.0);
    assert!(!same("double", "1.0", "1.05"));
    assert!(same_within("double", "1.0", "1.05", Some(0.1)));
    assert!(!same_within("double", "1.0", "1.05", Some(0.001)));
    assert!(same_within("real", "0.0", "0.5", Some(0.5)));
    assert!(same_within(
        "array(double)",
        "[1.0,null]",
        "[1.5,null]",
        wide
    ));
    for (ty, expected, actual) in [
        ("decimal(10,2)", "1.00", "1.01"),
        ("varchar", "1.0", "1.00"),
        ("varchar", "1.0", "1.0000000000000001"),
        ("json", "1.0", "1.5"),
        ("bigint", "1", "2"),
        ("array(decimal(3,1))", "[\"1.0\"]", "[\"1.1\"]"),
        ("double", "1.0", "NULL"),
    ] {
        assert!(!same_within(ty, expected, actual, wide), "{ty}");
    }
    let rules = Rules::resolve(None, false, "SELECT 1", wide);
    let text = compare_relations(&values("bigint", &["1"]), &values("bigint", &["2"]), &rules);
    assert!(text.to_string().contains("float epsilon 1000"), "{text}");
}

#[test]
fn exact_values_match_by_their_declared_type() {
    for (ty, value, other) in [
        ("varchar", "NULL", "\"NULL\""),
        ("varchar", "NULL", "\"\""),
        ("varchar", "a", "A"),
        ("boolean", "true", "false"),
        ("varbinary", "AAE=", "AAI="),
        ("date", "2024-01-01", "2024-01-02"),
        (
            "timestamp(3)",
            "2024-01-01 00:00:00.000",
            "2024-01-01 00:00:00.001",
        ),
        ("json", "{\"a\":1,\"a\":2}", "{\"a\":2}"),
        ("json", "{\"a\":1,\"a\":2}", "{\"a\":2,\"a\":1}"),
        ("json", "{\"a\":1,\"b\":2}", "{\"b\":2,\"a\":1}"),
        ("interval day to second", "0 00:00:01.000", "0 00:00:02.000"),
        ("array(bigint)", "[1,2]", "[2,1]"),
        ("array(bigint)", "[1,2]", "[1,2,2]"),
        ("array(bigint)", "[null]", "[]"),
        ("row(\"x\" bigint, \"y\" bigint)", "[1,2]", "[2,1]"),
        ("map(varchar, bigint)", "{\"a\":1}", "{\"a\":2}"),
        ("map(varchar, bigint)", "{\"a\":1}", "{\"b\":1}"),
        ("map(varchar, bigint)", "{\"a\":1}", "{\"a\":1,\"b\":1}"),
    ] {
        assert!(same(ty, value, value), "{ty}: {value}");
        assert!(!same(ty, value, other), "{ty}: {value} and {other}");
    }
}

fn result(ty: &str, rows: Vec<Vec<V>>) -> StatementResult {
    StatementResult {
        columns: vec![Column {
            name: "v".into(),
            type_name: ty.into(),
            type_signature: parse_type(ty).unwrap(),
        }],
        rows,
        query_id: "query".into(),
        pages: 1,
        update_type: None,
        update_count: None,
        terminal_stats: None,
    }
}

#[test]
fn live_results_compare_nested_floats_and_maps_without_a_golden() {
    let map = |entries: &[(f64, f32)]| {
        let entries = entries
            .iter()
            .map(|(key, value)| (V::Double(*key), V::Array(vec![V::Real(*value), V::Null])))
            .collect();
        Relation::from_result(&result(
            "map(double, array(real))",
            vec![vec![V::Map(entries)]],
        ))
        .unwrap()
    };
    let expected = map(&[(1.0, 100000.0), (2.0, 5.0)]);
    let equal = |actual| compare_relations(&expected, &actual, &ORDERED).is_equal();
    assert!(equal(map(&[(2.0, 5.0), (1.0, 100001.0)])));
    assert!(!equal(map(&[(2.0, 5.0), (1.0, 100002.0)])));
    // The key differs by less than the tolerance of a DOUBLE value.
    assert!(!equal(map(&[(2.0, 5.0), (1.0 + 1e-15, 100000.0)])));
}

#[test]
fn a_live_relation_requires_consistent_metadata_and_a_result_set() {
    let valid = result("bigint", vec![vec![V::Integer(1)]]);
    assert_eq!(
        Relation::from_result(&valid).unwrap(),
        values("bigint", &["1"])
    );
    let mut conflicting = valid.clone();
    conflicting.columns[0].type_signature = parse_type("integer").unwrap();
    assert!(Relation::from_result(&conflicting).is_err());
    let mut counted = valid.clone();
    counted.update_type = Some("INSERT".into());
    assert!(Relation::from_result(&counted).is_err());
    let mut short = valid;
    short.rows.push(Vec::new());
    assert!(Relation::from_result(&short).is_err());
}

#[test]
fn headers_are_compared_even_without_rows() {
    let expected = relation(&[("a", "bigint"), ("b", "row(\"x\" bigint)")], &[]);
    let compare = |columns: &[(&str, &str)]| {
        compare_relations(&expected, &relation(columns, &[]), &UNORDERED).difference
    };
    assert_eq!(
        compare(&[("a", "bigint"), ("b", "row(\"x\" bigint)")]),
        None
    );

    let renamed = compare(&[("z", "bigint"), ("b", "row(\"x\" bigint)")]).unwrap();
    assert_eq!(renamed.columns.len(), 1);
    assert!(renamed.columns[0].name_differs && !renamed.columns[0].type_differs);

    let field = compare(&[("a", "bigint"), ("b", "row(\"y\" bigint)")]).unwrap();
    assert_eq!(field.columns[0].column, 2);
    assert!(field.columns[0].type_differs && !field.columns[0].name_differs);

    let narrower = compare(&[("a", "bigint")]).unwrap();
    assert_eq!(
        narrower.column_count,
        Some(CountDifference {
            expected: 2,
            actual: 1
        })
    );
    assert_eq!(narrower.columns[0].actual, None);
}

#[test]
fn a_renamed_column_does_not_hide_a_value_difference() {
    let found = difference(
        &relation(
            &[("k", "bigint"), ("old", "bigint")],
            &[&["1", "5"], &["2", "6"]],
        ),
        &relation(
            &[("k", "bigint"), ("new", "bigint")],
            &[&["2", "7"], &["1", "5"]],
        ),
        &UNORDERED,
    );
    assert!(found.columns[0].name_differs);
    assert_eq!(found.cells.len(), 1);
    assert_eq!(
        (
            &*found.cells[0].name,
            &*found.cells[0].expected,
            &*found.cells[0].actual
        ),
        ("old", "6", "7")
    );
}

#[test]
fn unordered_rows_keep_their_multiplicity() {
    let expected = values("varchar", &["a", "a", "b"]);
    assert!(
        compare_relations(&expected, &values("varchar", &["b", "a", "a"]), &UNORDERED).is_equal()
    );
    let found = difference(&expected, &values("varchar", &["b", "b", "b"]), &UNORDERED);
    assert_eq!(found.pairing, None);
    assert!(found.cells.is_empty());
    let rows = |rows: &[novarocks_sql_test_library::golden::comparison::RowOccurrences]| {
        rows.iter()
            .map(|row| (row.count, row.values.join(",")))
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(&found.missing_rows), [(2, "a".to_string())]);
    assert_eq!(rows(&found.extra_rows), [(2, "b".to_string())]);

    let found = difference(&expected, &values("varchar", &["a", "b"]), &UNORDERED);
    assert_eq!(
        found.row_count,
        Some(CountDifference {
            expected: 3,
            actual: 2
        })
    );
    assert_eq!(rows(&found.missing_rows), [(1, "a".to_string())]);
    assert!(found.extra_rows.is_empty());
}

#[test]
fn float_rows_without_exact_columns_form_one_group_and_are_never_paired_by_guess() {
    let expected = values("double", &["2.0", "1.0", "-0.0"]);
    let close = values("double", &["0.0", "1.000000000001", "2.0"]);
    assert!(compare_relations(&expected, &close, &UNORDERED).is_equal());
    let found = difference(
        &expected,
        &values("double", &["0.0", "1.5", "2.0"]),
        &UNORDERED,
    );
    assert_eq!(found.pairing, None);
    assert_eq!(found.missing_rows[0].values, ["1.0"]);
    assert_eq!(found.missing_rows[0].first_row, 2);
    assert_eq!(found.extra_rows[0].values, ["1.5"]);
    assert_eq!((found.missing_rows.len(), found.extra_rows.len()), (1, 1));
}

#[test]
fn signed_zero_does_not_disturb_the_order_of_the_next_float() {
    let columns = [("a", "double"), ("b", "double")];
    assert!(
        compare_relations(
            &relation(&columns, &[&["-0.0", "2.0"], &["0.0", "1.0"]]),
            &relation(&columns, &[&["-0.0", "1.0"], &["0.0", "2.0"]]),
            &UNORDERED,
        )
        .is_equal()
    );
}

#[test]
fn an_ordered_failure_names_a_pure_row_order_difference() {
    let expected = values("bigint", &["1", "2", "3"]);
    let swapped = values("bigint", &["1", "3", "2"]);
    let comparison = compare_relations(&expected, &swapped, &ORDERED);
    let text = comparison.to_string();
    assert!(
        text.contains("only the row order differs, first at row 2"),
        "{text}"
    );
    assert!(comparison.difference.unwrap().only_row_order_differs);
    assert!(compare_relations(&expected, &swapped, &UNORDERED).is_equal());

    for (actual, rules) in [
        (values("bigint", &["1", "3", "4"]), ORDERED),
        (values("bigint", &["2", "1"]), ORDERED),
        (values("integer", &["1", "3", "2"]), ORDERED),
        (values("bigint", &["1", "3", "4"]), UNORDERED),
    ] {
        assert!(!difference(&expected, &actual, &rules).only_row_order_differs);
    }
}

#[test]
fn only_the_outermost_order_by_orders_a_result() {
    for ordered in [
        "SELECT a FROM t ORDER BY a",
        "SELECT a FROM t ORDER BY a LIMIT 5",
        "WITH t AS (SELECT 1 AS a) SELECT a FROM t ORDER BY a",
        "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a",
        "VALUES 2, 1 ORDER BY 1",
        "(SELECT a FROM t) ORDER BY a",
        "(SELECT a FROM t) UNION (SELECT a FROM u) ORDER BY a",
    ] {
        assert!(has_top_level_order(ordered), "{ordered}");
    }
    for unordered in [
        "SELECT a FROM t",
        "SELECT rank() OVER (ORDER BY a) FROM t",
        "SELECT array_agg(a ORDER BY a) FROM t",
        "SELECT a FROM (SELECT a FROM t ORDER BY a LIMIT 3) s",
        "SELECT a FROM t WHERE a = (SELECT b FROM u ORDER BY b LIMIT 1)",
        "WITH s AS (SELECT a FROM t ORDER BY a) SELECT a FROM s",
        "(SELECT a FROM t ORDER BY a LIMIT 1) UNION ALL (SELECT a FROM u ORDER BY a LIMIT 1)",
        "(SELECT a FROM t ORDER BY a) LIMIT 5",
        "(SELECT a FROM t ORDER BY a)",
        "((SELECT a FROM t UNION SELECT a FROM u ORDER BY a))",
        "EXPLAIN SELECT a FROM t ORDER BY a",
        "SHOW TABLES",
        "SELECT a FROM t ORDER BY",
        "",
    ] {
        assert!(!has_top_level_order(unordered), "{unordered}");
    }
}

#[test]
fn a_declaration_wins_over_the_manual_default_and_the_statement() {
    let sorted = "SELECT a FROM t ORDER BY a";
    let plain = "SELECT a FROM t";
    for (explicit, manual, statement, ordered, basis) in [
        (Some(true), false, plain, true, OrderBasis::Explicit),
        (Some(false), false, sorted, false, OrderBasis::Explicit),
        (Some(false), true, sorted, false, OrderBasis::Explicit),
        (None, true, plain, true, OrderBasis::ManualDefault),
        (None, true, sorted, true, OrderBasis::ManualDefault),
        (None, false, sorted, true, OrderBasis::TopLevelOrderBy),
        (None, false, plain, false, OrderBasis::None),
    ] {
        assert_eq!(
            Rules::resolve(explicit, manual, statement, Some(0.5)),
            Rules {
                ordered,
                order_basis: basis,
                epsilon: Some(0.5)
            },
            "{explicit:?} {manual} {statement}"
        );
    }
}

#[test]
fn each_result_of_one_step_uses_the_rules_of_its_own_statement() {
    let blocks = |rows: &[&[&str]]| {
        vec![
            typed(&[("v", "bigint")], rows),
            typed(&[("v", "bigint")], rows),
        ]
    };
    let expected = blocks(&[&["1"], &["2"]]);
    let actual = blocks(&[&["2"], &["1"]]);
    let rules = ["SELECT v FROM t", "SELECT v FROM t ORDER BY v"]
        .map(|statement| Rules::resolve(None, false, statement, None));
    let failure = compare_result_blocks(&expected, &actual, &rules).unwrap_err();
    assert!(failure.to_string().starts_with("block 2: "), "{failure}");
    let BlocksDifference::Blocks { blocks } = failure else {
        panic!("both sides hold two blocks");
    };
    let [block] = blocks.as_slice() else {
        panic!("only the ordered block differs");
    };
    let BlockContentDifference::Relation(comparison) = &block.difference else {
        panic!("both blocks are relations");
    };
    assert!(
        comparison
            .difference
            .as_ref()
            .unwrap()
            .only_row_order_differs
    );
}

#[test]
fn block_comparison_keeps_type_names_and_epsilon_responsibilities() {
    let block = |ty: &str, rows| blocks_from_results(&[result(ty, rows)]).unwrap();
    let expected = block("double", vec![vec![V::Double(2.0)], vec![V::Double(1.0)]]);
    let actual = block("double", vec![vec![V::Double(1.01)], vec![V::Double(2.0)]]);
    let compare = |actual: &[Block], ordered, epsilon| {
        let rules = Rules::resolve(Some(ordered), false, "", epsilon);
        compare_result_blocks(&expected, actual, &[rules])
    };
    assert_eq!(compare(&actual, false, Some(0.1)), Ok(()));
    assert!(compare(&actual, true, Some(0.1)).is_err());
    assert!(compare(&actual, false, None).is_err());
    let wrong_type = block("real", vec![vec![V::Real(2.0)], vec![V::Real(1.0)]]);
    let text = compare(&wrong_type, false, Some(1.0))
        .unwrap_err()
        .to_string();
    assert!(text.contains("type expected double, actual real"), "{text}");
}

#[test]
fn block_shape_and_legacy_failures_are_distinct() {
    let relation = typed(&[("v", "bigint")], &[&["1"]]);
    let legacy = Block::Legacy {
        names: vec!["v".into()],
        rows: vec![vec!["1".into()]],
    };
    let text = |expected: &[Block], actual: &[Block]| {
        compare_result_blocks(expected, actual, &vec![UNORDERED; actual.len()])
            .unwrap_err()
            .to_string()
    };
    assert_eq!(
        text(&[legacy], &[]),
        "legacy expectation pending conversion"
    );
    assert_eq!(
        text(std::slice::from_ref(&relation), &[]),
        "block count mismatch (actual=0, expected=1)"
    );
    assert_eq!(
        text(&[relation], &[shell_block("0\n1")]),
        "block 1: result block kind mismatch"
    );
}

#[test]
fn shell_output_is_compared_strictly_under_any_rules() {
    let rules = Rules {
        epsilon: Some(100.0),
        ..UNORDERED
    };
    let compare = |actual: &str| {
        compare_result_blocks(
            &[shell_block("0\nx\n1.0")],
            &[shell_block(actual)],
            &[rules],
        )
    };
    assert_eq!(compare("0\nx\n1.0"), Ok(()));
    for actual in ["0\n1.0\nx", "0\nx\n1.5", "1\nx\n1.0", "0\nx\n1.0\n\n"] {
        assert!(compare(actual).is_err(), "{actual:?}");
    }
}

#[test]
fn the_log_text_is_bounded_while_the_structure_is_complete() {
    let count = 1000;
    let expected = (0..count).map(|n| n.to_string()).collect::<Vec<_>>();
    let actual = (0..count)
        .map(|n| (n + 5000).to_string())
        .collect::<Vec<_>>();
    let column = |cells: &[String]| {
        values(
            "bigint",
            &cells.iter().map(String::as_str).collect::<Vec<_>>(),
        )
    };
    let comparison: Comparison =
        compare_relations(&column(&expected), &column(&actual), &UNORDERED);
    let text = comparison.to_string();
    assert!(text.lines().count() < 60, "{text}");
    assert!(text.contains("... 980 more"), "{text}");
    assert_eq!(
        comparison.difference.as_ref().unwrap().missing_rows.len(),
        count
    );
    let json = serde_json::to_value(&comparison).unwrap();
    assert_eq!(
        json["difference"]["extra_rows"].as_array().unwrap().len(),
        count
    );
    assert_eq!(json["rules"]["order_basis"], "none");
}
