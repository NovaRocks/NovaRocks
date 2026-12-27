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

use super::fixtures::{INITIAL, NestedInput, PackageResult, nested_input, result_package};
use arrow_schema::DataType;
use novarocks_connector_types::ConnectorRowMutationEffect;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan::{
    testkit::{
        constant_fixture::ConstantFixture,
        unit_fixture::{DefinitionFixture, seal_pure_unit},
    },
    *,
};
use novarocks_scalar_types::EvaluationDemand;

fn repeated_output() -> PackageResult {
    let fid = FragmentId::new(81);
    let event_node = NodeId::new(901);
    let mut scalars = ConstantFixture::new();
    let boolean = ValueType::new(DataType::Boolean, false);
    let truth = scalars.boolean(true, &boolean);
    let NestedInput {
        mut builder,
        constants,
        values: initial_values,
        types: [integer, nested, _],
    } = nested_input(fid, scalars);
    let expr = builder
        .define(event_node, integer, ExprKind::input(initial_values[0]))
        .unwrap();
    let nested_expr = builder
        .define(
            event_node,
            nested.clone(),
            ExprKind::input(initial_values[1]),
        )
        .unwrap();

    let predicate = builder.define(event_node, boolean, truth).unwrap();
    let value = builder
        .add_value(
            ValueType::new(DataType::Int64, true),
            ValueOrigin::NodeOutput {
                node: event_node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let effect = builder
        .add_value(
            ValueType::new(DataType::Int8, false),
            ValueOrigin::NodeOutput {
                node: event_node,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let nested_value = builder
        .add_value(
            nested,
            ValueOrigin::NodeOutput {
                node: event_node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    let events = [
        ConnectorRowMutationEffect::Delete,
        ConnectorRowMutationEffect::Replace,
        ConnectorRowMutationEffect::Insert,
    ]
    .into_iter()
    .enumerate()
    .map(|(index, effect)| ChangeEventSpec {
        predicate: if index % 2 == 0 {
            Some(builder.root_definition(
                event_node,
                predicate,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            ))
        } else {
            None
        },
        effect,
        assignments: if index % 2 == 0 {
            Box::from([
                ChangeAssignment::exact(
                    nested_value,
                    Some(builder.root_definition(
                        event_node,
                        nested_expr,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )),
                ),
                ChangeAssignment::exact(
                    value,
                    Some(builder.root_definition(
                        event_node,
                        expr,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )),
                ),
            ])
        } else {
            Box::from([
                ChangeAssignment::exact(value, None),
                ChangeAssignment::exact(nested_value, None),
            ])
        },
    })
    .collect::<Vec<_>>()
    .into_boxed_slice();
    let properties = builder.node_output_properties(INITIAL).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: event_node,
            inputs: Box::from([INITIAL]),
            required_inputs: Box::from([passthrough_requirement(&properties)]),
            output_properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: Distribution::Unconstrained,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: event_node,
                columns: Box::from([value, effect, nested_value, value]),
            },
            expressions: None,
            kind: NodeKind::ChangeEventExpand {
                events,
                effect_output: effect,
            },
        })
        .unwrap();

    seal_pure_unit(&mut builder, event_node);
    result_package(builder, fid, event_node, constants, 2, 81)
}

#[test]
fn mandatory_source_refuses_repeated_node_output_before_compiler() {
    let Err(error) = repeated_output() else {
        panic!("invalid duplicate NodeOutput");
    };
    assert!(error.downcast_ref::<FragmentStructureError>().is_some());
    assert!(error.to_string().contains("is not produced by this node"));
}
