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

//! Exercise the private route set and validate change-stream input ordinals.

use arrow::datatypes::DataType;

use super::super::contract::ConnectorWriteInputBinding;
use super::super::contract::test_support::simple_sql_write_plan_input;
use super::*;

fn output_columns() -> Vec<OutputColumn> {
    vec![
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(1),
            name: "before_value".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: true,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(2),
            name: "effect".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

            is_internal: true,
        },
    ]
}

fn ordinal(value: u32) -> WriteTargetOrdinal {
    WriteTargetOrdinal::try_new(value).expect("bounded ordinal")
}

fn route(byte: u8, effects: Vec<ConnectorRowMutationEffect>) -> ChangeStreamWriteLayoutRoute {
    route_at(byte, 0, effects)
}

fn route_at(
    byte: u8,
    write_target_ordinal: u32,
    effects: Vec<ConnectorRowMutationEffect>,
) -> ChangeStreamWriteLayoutRoute {
    ChangeStreamWriteLayoutRoute {
        requirements: novarocks_connector_api::connector::write_stack::ConnectorWriteRouteRequirements {
            colocation: novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::None,
            layout: novarocks_connector_api::connector::write_stack::ConnectorWriteLayoutPreference::None,
        },
        route_id: ConnectorWriteRouteId::from_bytes([byte; 32]),
        write_target_ordinal: ordinal(write_target_ordinal),
        accepted_effects: effects,
        input_ordinals: vec![ConnectorMutationRouteInput::new(
            ConnectorWriteFieldToken::from_bytes([byte; 32]),
            0,
        )],
        sink: simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal),
    }
}

#[test]
fn bind_layout_keeps_replace_fanout_as_two_opaque_routes() {
    let dag = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![
            route_at(1, 0, vec![ConnectorRowMutationEffect::Replace]),
            route_at(2, 1, vec![ConnectorRowMutationEffect::Replace]),
        ],
    })
    .expect("replace fanout is valid");
    assert_eq!(dag.routes.len(), 2);
    assert!(
        dag.routes
            .iter()
            .all(|route| { route.accepted_effects == [ConnectorRowMutationEffect::Replace] })
    );
}

/// A route's positions belong to the connector's signed input shape, and
/// the producer is read at those positions. A producer laid out in a
/// different order does not fail downstream -- the import takes its type
/// from the writer's declaration -- so a delete branch would receive a row
/// id cast into a data file path. The metadata columns are named on both
/// sides, so the disagreement is caught here.
#[test]
fn bind_layout_rejects_a_metadata_column_fed_from_the_wrong_producer_output() {
    let columns = vec![
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(1),
            name: crate::common::ICEBERG_ROW_ID_COL.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: true,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(2),
            name: "effect".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

            is_internal: true,
        },
    ];
    let mut route = route(1, vec![ConnectorRowMutationEffect::Delete]);
    route.sink.contract.input_columns = vec![novarocks_catalog_types::schema::ColumnDef {
        name: crate::common::ICEBERG_FILE_PATH_COL.to_string(),
        data_type: DataType::Utf8,
        nullable: false,
        write_default: None,
        logical_type: None,
    }];

    let error = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &columns,
        effect_output_ordinal: 1,
        routes: vec![route],
    })
    .expect_err("a row identity fed from the lineage column names no row");
    assert!(error.contains("_file"), "{error}");
    assert!(error.contains("_row_id"), "{error}");
}

/// The same check must not object to an ordinary data column: only the
/// four connector metadata columns have a name fixed on both sides, and an
/// expression feeding a target column is free to be named anything.
#[test]
fn bind_layout_accepts_an_ordinary_column_whose_producer_name_differs() {
    let columns = vec![
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(1),
            name: "sum_over_window".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: false,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(2),
            name: "effect".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

            is_internal: true,
        },
    ];
    bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &columns,
        effect_output_ordinal: 1,
        routes: vec![route(1, vec![ConnectorRowMutationEffect::Insert])],
    })
    .expect("a target column is bound by position, not by display name");
}

#[test]
fn bind_layout_rejects_duplicate_opaque_route_id() {
    let error = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![
            route_at(1, 0, vec![ConnectorRowMutationEffect::Delete]),
            route_at(1, 1, vec![ConnectorRowMutationEffect::Insert]),
        ],
    })
    .expect_err("duplicate route id");
    assert!(error.contains("duplicate opaque route id"));
}

#[test]
fn bind_layout_rejects_foreign_partition_token() {
    let mut route = route(1, vec![ConnectorRowMutationEffect::Delete]);
    route.requirements.colocation =
        novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(vec![
            ConnectorWriteFieldToken::from_bytes([9; 32]),
        ]);
    let error = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![route],
    })
    .expect_err("foreign partition token");
    assert!(error.contains("requirement token is not bound"));
}

/// A begin session may hand its targets over in any order. Binding puts the
/// router's branches back into write-target order so branch `i` is the
/// writer the finish node will expect at ordinal `i`.
#[test]
fn bind_layout_orders_routes_by_write_target_ordinal() {
    let dag = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![
            route_at(2, 1, vec![ConnectorRowMutationEffect::Insert]),
            route_at(1, 0, vec![ConnectorRowMutationEffect::Delete]),
        ],
    })
    .expect("routes are dense even though they arrived out of order");
    assert_eq!(
        dag.routes
            .iter()
            .map(|route| route.write_target_ordinal.get())
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(
        dag.routes[0].route_id,
        ConnectorWriteRouteId::from_bytes([1; 32])
    );
}

/// A gapped target set means the session and the plan disagree about which
/// writers exist; routing rows against it would silently feed the wrong
/// branch, so it fails at bind.
#[test]
fn bind_layout_rejects_a_write_target_ordinal_outside_the_dense_set() {
    let error = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![
            route_at(1, 0, vec![ConnectorRowMutationEffect::Delete]),
            route_at(2, 7, vec![ConnectorRowMutationEffect::Insert]),
        ],
    })
    .expect_err("gapped write target ordinals");
    assert!(error.contains("write target ordinal 7"), "{error}");
    assert!(error.contains("dense from zero in route order"), "{error}");
}

#[test]
fn bind_layout_uses_exact_ordinal_despite_duplicate_case_conflicting_aliases() {
    let columns = vec![
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(1),
            name: "OrderKey".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: false,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(2),
            name: "orderkey".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: false,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(3),
            name: "OrderKey".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: false,
        },
        OutputColumn {
            column_id: crate::column_id::ColumnId::new_for_test(4),
            name: "effect".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

            is_internal: true,
        },
    ];
    let mut exact_route = route(1, vec![ConnectorRowMutationEffect::Insert]);
    exact_route.input_ordinals[0] =
        ConnectorMutationRouteInput::new(exact_route.input_ordinals[0].token(), 2);

    let dag = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &columns,
        effect_output_ordinal: 3,
        routes: vec![exact_route],
    })
    .expect("display aliases do not participate in route identity");

    assert_eq!(dag.routes[0].input_ordinals[0].input_ordinal(), 2);
}

#[test]
fn bind_layout_preserves_repeated_output_occurrences_and_partition_position() {
    let first = ConnectorWriteFieldToken::from_bytes([3; 32]);
    let second = ConnectorWriteFieldToken::from_bytes([4; 32]);
    let mut repeated = route(1, vec![ConnectorRowMutationEffect::Insert]);
    repeated.input_ordinals = vec![
        ConnectorMutationRouteInput::new(first, 0),
        ConnectorMutationRouteInput::new(second, 0),
    ];
    repeated.requirements.colocation =
        novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(vec![
            second,
        ]);

    let dag = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![repeated],
    })
    .expect("distinct tokens may select the same producer occurrence");

    assert_eq!(route_output_ordinals(&dag.routes[0]), vec![0, 0]);
    assert_eq!(
        dag.routes[0].requirements.colocation,
        novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(vec![
            second
        ])
    );
    assert_eq!(dag.routes[0].input_ordinals[1].token(), second);
}

#[test]
fn bind_layout_still_rejects_duplicate_route_input_tokens() {
    let token = ConnectorWriteFieldToken::from_bytes([3; 32]);
    let mut duplicate = route(1, vec![ConnectorRowMutationEffect::Insert]);
    duplicate.input_ordinals = vec![
        ConnectorMutationRouteInput::new(token, 0),
        ConnectorMutationRouteInput::new(token, 0),
    ];

    let error = bind_change_stream_write_layout(ChangeStreamWriteLayoutRequest {
        producer_output_columns: &output_columns(),
        effect_output_ordinal: 1,
        routes: vec![duplicate],
    })
    .expect_err("route input tokens remain unique identities");

    assert!(error.contains("duplicate input token"), "{error}");
}
