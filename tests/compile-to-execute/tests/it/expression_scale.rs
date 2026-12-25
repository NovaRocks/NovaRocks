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

//! Large hand-built expression units through validation, the package codec,
//! local compilation and evaluation. Planning SQL text of this size takes too
//! long in a debug build. The counts only pass limits that used to exist and
//! are not a new contract.

use crate::{
    compiler_results::{compile_options, validate_package},
    deep_expressions::evaluate_root,
    programs::producer_root,
};
use arrow::{
    array::{ArrayRef, BooleanArray, Int64Array},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_expression_types::{BoundExprSetBuilder, ExprId, ExprKind, RootScope, ValueId};
use novarocks_physical_plan::{
    FragmentBuilder, FragmentId, FragmentSink, OutputPort, PipelineDopDomain, PlanBuilder,
    PlanLimits, PlanVersionId, ResultField, ResultPort, ResultValueDomain, StagePlacementPolicy,
    ValueOrigin, ValueType, extract_fragment_packages_input_derived,
};
use novarocks_plan_codec::{
    physical_package_v2::{PackageDecodeLimits, decode_fragment_package, encode_fragment_package},
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, EvaluationDemand};
use novarocks_sql_testkit::packages::Control;
use prost::Message;
use std::{collections::BTreeMap, sync::Arc};

/// Project one Boolean expression over `columns` and evaluate it after a full
/// package round trip. `uses` is the unit's expanded use count.
fn evaluate(
    columns: Vec<ArrayRef>,
    uses: usize,
    expression: impl FnOnce(&mut BoundExprSetBuilder, &[(ValueId, ValueType)]) -> ExprId,
) -> ArrayRef {
    let boolean = ValueType::new(DataType::Boolean, true);
    let id = FragmentId::new(0);
    let mut builder = FragmentBuilder::new(id);
    let source = builder.reserve_node_id().unwrap();
    let inputs = columns
        .iter()
        .zip(0..)
        .map(|(column, output_ordinal)| {
            let ty = ValueType::new(column.data_type().clone(), true);
            let origin = ValueOrigin::NodeOutput {
                node: source,
                output_ordinal,
            };
            (builder.add_value(ty.clone(), origin).unwrap(), ty)
        })
        .collect::<Vec<_>>();
    let outputs = inputs.iter().map(|(value, _)| *value).collect();
    builder.add_values(source, Box::from([]), outputs).unwrap();

    let node = builder.reserve_node_id().unwrap();
    let unit = builder.unit(node).unwrap();
    let definition = expression(unit, &inputs);
    let root = unit
        .root(definition, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let value = builder
        .add_value(boolean.clone(), ValueOrigin::Expr { node, root })
        .unwrap();
    builder
        .add_project(node, source, Box::from([(root, value)]), Box::from([value]))
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = builder
        .take_unit_builder(node)
        .unwrap()
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([1; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(ResultPort {
        fragment: id,
        output: OutputPort {
            node,
            columns: Box::from([value]),
        },
        fields: Box::from([ResultField {
            domain: ResultValueDomain::Plain,
            name: "result".into(),
            alias: None,
            value,
            ty: boolean,
        }]),
    })
    .unwrap();
    let plan = plan.finish_observed(&Control).unwrap();

    let mut packages = extract_fragment_packages_input_derived(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        PlanLimits::FROZEN,
        &Control,
    )
    .unwrap();
    let wire = encode_fragment_package(&packages.remove(&id).unwrap(), &Control)
        .unwrap()
        .encode_to_vec();
    let model = FragmentDecodeResourceModel::try_new(&Control).unwrap();
    let decoded =
        decode_fragment_package(&wire, &model, &PackageDecodeLimits::FROZEN, &Control).unwrap();
    assert_eq!(
        decoded
            .fragment()
            .unit(node)
            .unwrap()
            .control_flow()
            .uses()
            .len(),
        uses
    );
    let program = novarocks_local_compiler::compile_fragment(
        validate_package(Arc::new(decoded)),
        &novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue(),
        compile_options(),
        &Control,
    )
    .unwrap();
    let (program, site) = producer_root(&BTreeMap::from([(id, Arc::new(program))]));
    let schema = program
        .unit(site.unit)
        .unwrap()
        .scope(RootScope::Port(0))
        .unwrap()
        .schema()
        .clone();
    let input = RecordBatch::try_new(schema, columns).unwrap();
    let (values, errors) = evaluate_root(&program, site, &input);
    assert!(errors.is_empty());
    values
}

#[test]
fn a_shared_graph_expands_past_sixty_five_thousand_uses() {
    let column: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None]));
    // Each layer reads the previous one twice, so the result follows the leaf.
    let values = evaluate(vec![Arc::clone(&column)], 131_071, |unit, inputs| {
        let (value, ty) = &inputs[0];
        let leaf = unit.add(None, ty.clone(), ExprKind::input(*value)).unwrap();
        (0..16).fold(leaf, |layer, _| {
            unit.add(
                None,
                ty.clone(),
                ExprKind::Conjunction {
                    args: Box::from([layer, layer]),
                },
            )
            .unwrap()
        })
    });
    assert_eq!(values.to_data(), column.to_data());
}

#[test]
fn the_last_of_a_quarter_million_definitions_decides_the_result() {
    const TERMS: usize = 262_144;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 1, 1])),
        Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
    ];
    // Only the last term reads the second column.
    let values = evaluate(columns, 2 * TERMS + 1, |unit, inputs| {
        let boolean = ValueType::new(DataType::Boolean, false);
        let [first, last] = [0, 1].map(|column: usize| {
            let (value, ty) = &inputs[column];
            unit.add(None, ty.clone(), ExprKind::input(*value)).unwrap()
        });
        let args = (1..=TERMS)
            .map(|term| {
                let expr = if term == TERMS { last } else { first };
                let kind = ExprKind::IsNull {
                    expr,
                    negated: true,
                };
                unit.add(None, boolean.clone(), kind).unwrap()
            })
            .collect();
        unit.add(
            None,
            ValueType::new(DataType::Boolean, true),
            ExprKind::Conjunction { args },
        )
        .unwrap()
    });
    let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(true), Some(false), Some(true)]
    );
}
