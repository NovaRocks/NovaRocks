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

//! Check private scope lookups and retained column provenance.

use super::*;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn test_factory() -> Rc<RefCell<ColumnRefFactory>> {
    Rc::new(RefCell::new(ColumnRefFactory::new()))
}

fn col(name: &str, ty: DataType, nullable: bool) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        data_type: ty,
        nullable,
        write_default: None,
        logical_type: None,
    }
}

#[test]
fn table_json_list_provenance_uses_complete_declaration_with_empty_metadata() {
    use novarocks_catalog_types::schema::SqlType;
    use novarocks_scalar_types::ValueLogicalType;
    let factory = test_factory();
    let mut scope = AnalyzerScope::new(factory.clone());
    for (name, carrier, logical, expected) in [
        ("j", DataType::LargeBinary, SqlType::Json, true),
        ("s", DataType::Utf8, SqlType::String, false),
    ] {
        let column = ColumnDef {
            name: name.into(),
            data_type: DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item", carrier, true,
            ))),
            nullable: true,
            write_default: None,
            logical_type: Some(SqlType::Array(Box::new(logical))),
        };
        let id = scope
            .add_table_column(
                Some("t"),
                &column,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
        assert_eq!(factory.borrow().has_json_list_provenance(id), expected);
        let (_, declared) = scope.resolve_value_type(Some("t"), name).unwrap();
        assert_eq!(
            declared.value_type().child_type_at(0).unwrap().domain(),
            if expected {
                Some(ValueLogicalType::Json)
            } else {
                None
            }
        );
        let DataType::List(field) = declared.data_type() else {
            panic!("list")
        };
        assert!(field.metadata().as_arc().is_none());
    }
}

#[test]
fn rejects_row_id_on_non_iceberg_table() {
    let mut scope = AnalyzerScope::new(test_factory());
    scope
        .add_table(
            Some("t"),
            &[col("id", DataType::Int64, false)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    let err = scope.resolve(None, "_row_id").expect_err("must fail");
    assert!(err.contains("only available on Iceberg v3 tables (table is not Iceberg v3)"));
}

#[test]
fn source_level_lookup_preserves_unknown_column_code_and_span() {
    let scope = AnalyzerScope::new(test_factory());
    let span = Span::new(7, 14);
    let error = scope
        .resolve_at(None, "missing", span)
        .expect_err("must fail");

    assert_eq!(error.code().as_str(), "sql.analyze.unknown_column");
    assert_eq!(error.span(), Some(span));
    assert_eq!(error.message(), "Column 'missing' cannot be resolved.");
}

#[test]
fn rejects_row_id_on_v2_iceberg_table_no_metadata_added() {
    let mut scope = AnalyzerScope::new(test_factory());
    scope
        .add_table(
            Some("ice"),
            &[col("id", DataType::Int64, false)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    // V2 path adds no row-lineage metadata columns.
    let err = scope.resolve(None, "_row_id").expect_err("must fail");
    assert!(err.contains("only available on Iceberg v3 tables (table is not Iceberg v3)"));
}

#[test]
fn accepts_row_id_on_v3_row_lineage_table() {
    let mut scope = AnalyzerScope::new(test_factory());
    scope
        .add_table(
            Some("ice"),
            &[col("id", DataType::Int64, false)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    scope
        .add_iceberg_metadata_columns(
            "ice",
            &[
                col("_row_id", DataType::Int64, false),
                col("_last_updated_sequence_number", DataType::Int64, false),
            ],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    let (_id, ty, nullable) = scope.resolve(None, "_row_id").expect("ok");
    assert_eq!(ty, DataType::Int64);
    assert!(!nullable);
}

#[test]
fn select_star_does_not_expose_row_lineage_pseudo_columns() {
    let mut scope = AnalyzerScope::new(test_factory());
    scope
        .add_table(
            Some("ice"),
            &[col("id", DataType::Int64, false)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    scope
        .add_iceberg_metadata_columns(
            "ice",
            &[col("_row_id", DataType::Int64, false)],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    let names: Vec<_> = scope
        .iter_columns()
        .map(|(_, n, _, _, _)| n.as_str())
        .collect();
    assert_eq!(names, vec!["id"]);
}

#[test]
fn compound_names_stop_at_the_nearest_column_prefix() {
    let factory = test_factory();
    let ty = FunctionValueType::new(DataType::Int32, false);
    let t = novarocks_sql_parser::build::ident("t", false);
    let k = novarocks_sql_parser::build::ident("k", false);
    let mut outer = AnalyzerScope::new(factory.clone());
    let outer_id = outer.add_column(Some("t"), "k", ty.clone());
    let mut local = AnalyzerScope::new(factory.clone());
    let local_id = local.add_column(Some("q"), "t", ty.clone());
    local.bind_enclosing(&outer);
    assert_eq!(local.compound_base(&[&t, &k]).unwrap().0, 0);
    assert_eq!(local.level(local_id), 0);
    assert_eq!(local.level(outer_id), 1);
    assert_eq!(local.iter_columns().count(), 1);
    let mut inner = AnalyzerScope::new(factory.clone());
    inner.include_outer(&local);
    assert_eq!(inner.compound_base(&[&t, &k]).unwrap().0, 0);
    let mut peer = AnalyzerScope::new(factory);
    peer.add_column(Some("t"), "k", ty);
    peer.add_column(
        Some("q"),
        "t",
        FunctionValueType::new(DataType::Int64, false),
    );
    assert_eq!(peer.compound_base(&[&t, &k]).unwrap().0, 1);
}
