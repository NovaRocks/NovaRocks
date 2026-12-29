// SPDX-License-Identifier: Apache-2.0

use novarocks_sql_parser::{
    ast::{self, TrinoStatement},
    parser,
};
use novarocks_table_write::{
    dml::mutation::prepare_trino_merge_shape,
    execution::{mutation::OwnedMutationStatement, mutation_flow::PreparedMergeAction},
};

#[test]
fn trino_merge_preserves_an_authored_derived_source_and_both_existing_actions() {
    let sql = "MERGE INTO c.s.dst@audit AS d USING (SELECT 1 AS id) AS s ON d.id = s.id \
               WHEN MATCHED AND s.id = 1 THEN UPDATE SET id = 7 \
               WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)";
    let TrinoStatement::Merge(merge) = parser::parse_statement(sql).unwrap() else {
        panic!("expected MERGE");
    };
    let OwnedMutationStatement::Merge(merge) = prepare_trino_merge_shape(merge, sql).unwrap()
    else {
        panic!("expected prepared MERGE");
    };
    let (name, reference) = merge.table.table_and_reference().unwrap();
    assert_eq!(name.parts, ["c", "s", "dst"]);
    assert_eq!(reference, "audit");
    assert_eq!(merge.target_alias.unwrap().value, "d");
    let ast::Relation::Aliased(alias) = merge.source else {
        panic!("named source")
    };
    assert_eq!(alias.alias.value, "s");
    let ast::Relation::TableSubquery(query) = alias.relation.as_ref() else {
        panic!("derived source")
    };
    let span = query.query.span;
    assert_eq!(&sql[span.start()..span.end()], "SELECT 1 AS id");
    let [matched, other] = &merge.clauses[..] else {
        panic!("two clauses")
    };
    let span = matched.predicate.as_ref().unwrap().span();
    assert_eq!(&sql[span.start()..span.end()], "s.id = 1");
    let PreparedMergeAction::Update { assignments } = &matched.action else {
        panic!("UPDATE")
    };
    assert_eq!(assignments[0].column, "id");
    let PreparedMergeAction::Insert(insert) = &other.action else {
        panic!("INSERT")
    };
    assert_eq!(insert.columns[0].value, "id");
    let span = insert.columns[0].span;
    assert_eq!(&sql[span.start()..span.end()], "id");
    let span = insert.values[0].span();
    assert_eq!(&sql[span.start()..span.end()], "s.id");
}

#[test]
fn merge_keeps_relation_aliases_and_authored_clause_order() {
    for relation in [
        "(VALUES (1,2)) AS src(a,b)",
        "stage AS src(a,b)",
        "(SELECT 1,2) AS src(a,b)",
        "(SELECT 1,2)",
    ] {
        let sql = format!(
            "MERGE INTO d USING {relation} ON TRUE WHEN MATCHED AND FALSE THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (2) WHEN MATCHED THEN UPDATE SET id = 3 WHEN NOT MATCHED THEN INSERT VALUES (4)"
        );
        let TrinoStatement::Merge(node) = parser::parse_statement(&sql).unwrap() else {
            panic!("MERGE")
        };
        let source = node.source.clone();
        let OwnedMutationStatement::Merge(merge) = prepare_trino_merge_shape(node, &sql).unwrap()
        else {
            panic!("MERGE")
        };
        assert_eq!(merge.source, source);
        assert!(
            merge
                .clauses
                .windows(2)
                .all(|pair| pair[0].span.start() < pair[1].span.start())
        );
        use PreparedMergeAction::*;
        assert!(matches!(
            &merge.clauses.iter().map(|c| &c.action).collect::<Vec<_>>()[..],
            [Delete, Insert(_), Update { .. }, Insert(_)]
        ));
    }
}

#[test]
fn reports_insert_width_at_its_own_clause() {
    let sql = "MERGE INTO d USING s ON TRUE WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (x, y) VALUES (1)";
    let TrinoStatement::Merge(node) = parser::parse_statement(sql).unwrap() else {
        panic!("MERGE")
    };
    let error = prepare_trino_merge_shape(node, sql).unwrap_err();
    let error = error.user_error().unwrap();
    assert_eq!(
        error.message(),
        "MERGE INSERT column and value counts differ"
    );
    assert_eq!(
        error.location().unwrap().column() as usize,
        sql.find("WHEN NOT MATCHED").unwrap() + 1
    );
}
