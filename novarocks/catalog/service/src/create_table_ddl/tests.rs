// SPDX-License-Identifier: Apache-2.0

//! Reparse the private display projection to check both kinds of quoting.
use super::*;
use novarocks_sql_parser::parser::parse_statement;

#[test]
fn displayed_schema_preserves_qualified_names_owner_and_location() {
    for (kind, owner) in [
        (
            StatementPrincipalKind::User,
            ConnectorSchemaOwner::User("a\"b".into()),
        ),
        (
            StatementPrincipalKind::Role,
            ConnectorSchemaOwner::Role("a\"b".into()),
        ),
    ] {
        let sql = render_schema(
            "hive",
            "odd\"name",
            ConnectorSchemaDefinition {
                location: Some("s3://warehouse/d'1".into()),
                owner: Some(owner),
            },
        )
        .unwrap();
        assert!(sql.contains("'s3://warehouse/d''1'"), "{sql}");
        let TrinoStatement::CreateSchema(schema) = parse_statement(&sql).unwrap() else {
            panic!("{sql}")
        };
        assert_eq!(schema.schema_name.parts[1].value, "odd\"name");
        let p = schema.principal.unwrap();
        assert_eq!(p.kind, kind);
        assert_eq!(p.name.value, "a\"b");
    }
    assert_eq!(
        render_schema(
            "lake",
            "sales",
            ConnectorSchemaDefinition {
                location: None,
                owner: None
            }
        )
        .unwrap(),
        "CREATE SCHEMA lake.sales"
    );
}

#[test]
fn ordered_properties_and_nested_field_names_survive_table_rendering() {
    let mut ty = build::row_type(vec![RowDataTypeField {
        name: Some(build::ident("row\"field", true)),
        data_type: build::type_name(
            build::ident("ARRAY", false),
            vec![build::type_parameter(build::simple_type("INT"))],
        ),
        span: SYNTHETIC,
    }]);
    display_type(&mut ty);
    let element = TrinoTableElement::Column(AstBox::new(TrinoColumnDefinition {
        name: build::object_name(vec![build::ident_from_catalog("select")]).unwrap(),
        data_type: ty,
        default_value: None,
        nullable: true,
        properties: Default::default(),
        comment: Some("column's label".into()),
        span: SYNTHETIC,
    }));
    let sql = render_definition(
        ["warehouse", "sales", "odd\"table"],
        vec![element],
        vec![
            (
                "partitioned_by".into(),
                DdlPropertyValue::ArrayVarchar(vec![Some("p".into())]),
            ),
            ("format".into(), DdlPropertyValue::Varchar("PARQUET".into())),
        ],
        Some("table's label".into()),
    )
    .unwrap();
    assert!(
        sql.contains(r#""select" ROW("row""field" array(integer))"#),
        "{sql}"
    );
    assert!(sql.contains("COMMENT 'column''s label'"));
    assert!(sql.contains("COMMENT 'table''s label'"));
    assert!(sql.find("format =").unwrap() < sql.find("partitioned_by =").unwrap());
    let TrinoStatement::CreateTable(table) = parse_statement(&sql).unwrap() else {
        panic!("{sql}")
    };
    assert_eq!(table.name.parts[2].value, "odd\"table");
}
