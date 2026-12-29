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
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;
fn route(width: i32) -> DmlChangeStreamRoute {
    use novarocks_connector_api::connector::write_stack::{
        ConnectorWriteColocation, ConnectorWriteLayoutPreference, ConnectorWriteRouteRequirements,
    };
    use novarocks_connector_types::WriteTargetOrdinal;
    use novarocks_sql::planning::dml::{
        ConnectorWriteInputBinding, DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget,
        DmlWriteTargetField,
    };
    let column = novarocks_catalog_types::schema::ColumnDef::from_value_type(
        "v".into(),
        FunctionValueType::new(DataType::Binary, false),
        None,
    )
    .unwrap();
    let binding = novarocks_sql::binding::SqlTableBindingAllocator::new_unique()
        .unwrap()
        .allocate()
        .unwrap();
    let target = DmlWriteTarget {
        binding,
        catalog: "ice".into(),
        namespace: "db".into(),
        table: "t".into(),
        fields: vec![DmlWriteTargetField {
            token: novarocks_connector_types::ConnectorWriteFieldToken::from_bytes([1; 32]),
            column: column.clone(),
            storage_type: Some(FunctionValueType::new(
                DataType::FixedSizeBinary(width),
                false,
            )),
            is_hidden: false,
        }],
    };
    let sink = DmlWritePlanInput::try_new(
        DmlWriteSinkMode::Data,
        target,
        vec![column],
        ConnectorWriteInputBinding::RootOutputByOrdinal,
    )
    .unwrap();
    DmlChangeStreamRoute {
        route_id: novarocks_connector_types::ConnectorWriteRouteId::from_bytes([1; 32]),
        write_target_ordinal: WriteTargetOrdinal::try_new(1).unwrap(),
        accepted_effects: vec![novarocks_connector_types::ConnectorRowMutationEffect::Replace],
        input_ordinals: vec![
            novarocks_connector_api::connector::ConnectorMutationRouteInput::new(
                novarocks_connector_types::ConnectorWriteFieldToken::from_bytes([1; 32]),
                0,
            ),
        ],
        requirements: ConnectorWriteRouteRequirements {
            colocation: ConnectorWriteColocation::None,
            layout: ConnectorWriteLayoutPreference::None,
        },
        sink,
    }
}
fn query(sql: &str) -> ast::Query {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    query.clone()
}
fn source_columns() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
    vec![
        novarocks_catalog_types::schema::ColumnDef::from_value_type(
            "v".into(),
            FunctionValueType::new(DataType::FixedSizeBinary(4), false),
            None,
        )
        .unwrap(),
    ]
}
#[test]
fn update_generated_occurrences_retain_original_storage_and_user_span() {
    let query = query("SELECT 1, 2, 3, 4, 5, 6, t.v, NULL AS __nr_new_v FROM t");
    let assignments = mutation_write_assignments(
        &query,
        &DmlChangeStreamKind::Update {
            layout: DmlMatchLayout {
                file: 0,
                position: 1,
                row_id: Some(2),
                file_metadata: Some([4, 5]),
                action: None,
                columns: vec![DmlMatchColumn {
                    before: 6,
                    update: Some(7),
                    insert: None,
                }],
            },
            target_columns: source_columns(),
        },
        &[route(4)],
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        assignments
            .sites()
            .iter()
            .map(|site| site.output_ordinal())
            .collect::<Vec<_>>(),
        [6, 7]
    );
    assert_eq!(
        assignments.sites()[0].input().data_type(),
        &DataType::Binary
    );
    assert_eq!(
        assignments.sites()[0].storage().unwrap().data_type(),
        &DataType::FixedSizeBinary(4)
    );
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT");
    };
    let ast::SelectItem::SingleColumn(single_column) = &select.projection[7] else {
        panic!("assignment");
    };
    let Some(_) = &single_column.alias else {
        panic!("assignment");
    };
    let expr = &single_column.expression;

    assert_eq!(assignments.sites()[1].source_span(), Some(expr.span()));
}
#[test]
fn merge_delete_only_has_no_data_projection_and_ambiguous_data_declarations_reject() {
    let query = query("SELECT 1, 2, 3, 4, 5, 6, 0, NULL AS v, NULL AS __nr_new_v FROM t");
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let delete = DmlChangeStreamKind::Merge {
        layout: DmlMatchLayout {
            file: 0,
            position: 1,
            row_id: Some(2),
            file_metadata: Some([4, 5]),
            action: Some(6),
            columns: vec![DmlMatchColumn {
                before: 7,
                update: Some(8),
                insert: None,
            }],
        },
        target_columns: source_columns(),
        primary: None,
        clauses: vec![DmlMergeClause {
            effect: MergeEffect::Delete,
            values: vec![],
        }],
    };
    assert!(
        mutation_write_assignments(&query, &delete, &[], &control)
            .unwrap()
            .is_none()
    );
    let update = DmlChangeStreamKind::Merge {
        layout: DmlMatchLayout {
            file: 0,
            position: 1,
            row_id: Some(2),
            file_metadata: Some([4, 5]),
            action: Some(6),
            columns: vec![DmlMatchColumn {
                before: 7,
                update: Some(8),
                insert: None,
            }],
        },
        target_columns: source_columns(),
        primary: None,
        clauses: vec![DmlMergeClause {
            effect: MergeEffect::Replace,
            values: vec![(0, 8)],
        }],
    };
    assert!(mutation_write_assignments(&query, &update, &[route(4), route(8)], &control).is_err());
}
