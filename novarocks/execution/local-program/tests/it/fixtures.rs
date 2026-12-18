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

//! The integration target supplies the numeric catalogue and an empty expression environment.

pub(crate) mod relational;

use novarocks_functions::ConstantValue;
pub(crate) use novarocks_local_program::testkit::{
    Control, boolean, integer, integer_typed, policy, root,
};
use novarocks_scalar_types::{CompilePhase, FunctionValueType};
use std::sync::Arc;
pub(crate) fn int32(value: i32) -> ConstantValue {
    let ty = FunctionValueType::new(arrow_schema::DataType::Int32, false);
    ConstantValue::from_i32(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}

pub(crate) fn utf8(value: &str) -> ConstantValue {
    let ty = FunctionValueType::new(arrow_schema::DataType::Utf8, false);
    ConstantValue::from_utf8(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}

pub(crate) fn read_unit(
    layout: &novarocks_local_program::StaticLayout,
    ordinal_types: &[FunctionValueType],
    values: &[(novarocks_expression_types::ValueId, FunctionValueType)],
    roots: &[(usize, novarocks_scalar_types::EvaluationDemand)],
) -> Arc<novarocks_expression::CompiledExprSet> {
    novarocks_local_program::testkit::read_unit(
        layout,
        ordinal_types,
        values,
        roots,
        &actual_rng_catalogue(),
        novarocks_expression::EvaluationEnvironment {
            constants: &novarocks_constant_types::ConstantPools::empty(),
            parameters: &novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        },
    )
}

pub(crate) fn constant_unit(
    values: &[ConstantValue],
    roots: &[(usize, novarocks_scalar_types::EvaluationDemand)],
) -> Arc<novarocks_expression::CompiledExprSet> {
    novarocks_local_program::testkit::constant_unit(
        values,
        roots,
        &actual_rng_catalogue(),
        novarocks_expression::EvaluationEnvironment {
            constants: &novarocks_constant_types::ConstantPools::empty(),
            parameters: &novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        },
    )
}

pub(crate) fn actual_rng_catalogue() -> novarocks_functions::PureEngineFunctionCatalog {
    novarocks_local_program::testkit::rng_catalogue(&novarocks_numeric_functions::NumericFunctions)
}

/// A real invocation-only owner keeps a large reachable static subtree inert.
/// This isolates the original fragment definition sum from the use-reference sum.
pub(crate) fn large_static_unit(count: usize) -> Arc<novarocks_expression::CompiledExprSet> {
    use arrow_schema::{DataType, Field};
    use novarocks_constant_types::*;
    use novarocks_expression::*;
    use novarocks_expression_types::*;
    use novarocks_functions::*;
    use novarocks_scalar_types::*;
    use std::collections::BTreeMap;
    assert!(count >= 6);
    use novarocks_functions::{
        CallArgumentUses, CallEffectInput, FunctionArgument, FunctionBindingRequest,
        PureCallPreparation, ScopedExpressionEffects,
    };
    let metadata = novarocks_functions::testkit::bundle_metadata(&[
        &novarocks_collection_functions::CollectionFunctions,
    ]);
    let catalog =
        novarocks_functions::testkit::scalar_subset(&metadata, &["__array_struct_subfield"]);
    let source_type = ValueType::new(
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Arc::new(Field::new("item", DataType::Int32, true))].into()),
            true,
        ))),
        true,
    );
    let field_type = ValueType::new(DataType::Utf8, true);
    let extra_type = ValueType::new(DataType::Boolean, false);
    let field = ConstantValue::from_utf8(
        Arc::new(Field::new("field", DataType::Utf8, true)),
        field_type.clone(),
        "item",
        policy(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let mut pools = ConstantPools::empty();
    pools
        .insert(ConstantPoolId::new(12), field.pool().clone())
        .unwrap();
    let arguments = [
        FunctionArgument::Value {
            value_type: source_type.clone(),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: field_type.clone(),
            constant: Some(field.clone()),
        },
        FunctionArgument::Value {
            value_type: extra_type.clone(),
            constant: None,
        },
    ];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 3,
        expected_result_type: None,
    };
    let c = Control;
    let bound = catalog
        .metadata()
        .resolve_bound_user("__array_struct_subfield", FunctionKind::Scalar, request, &c)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let FunctionResultType::Scalar(result) = &selected.result_type else {
        panic!("scalar")
    };
    let mut b = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: MAX_CONTROL_DEPTH,
    });
    let deciding = crate::fixtures::boolean(true);
    pools
        .insert(ConstantPoolId::new(13), deciding.pool().clone())
        .unwrap();
    let static_children = (0..count - 4)
        .map(|_| {
            b.add(
                None,
                extra_type.clone(),
                ExprKind::Constant(ConstantReference {
                    pool: ConstantPoolId::new(13),
                    ordinal: deciding.ordinal(),
                }),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let ids = [
        b.add(None, source_type.clone(), ExprKind::input(ValueId::new(1)))
            .unwrap(),
        b.add(
            None,
            field_type.clone(),
            ExprKind::Constant(ConstantReference {
                pool: ConstantPoolId::new(12),
                ordinal: field.ordinal(),
            }),
        )
        .unwrap(),
        b.add(
            None,
            extra_type.clone(),
            ExprKind::Conjunction {
                args: static_children.into_boxed_slice(),
            },
        )
        .unwrap(),
    ];
    let call = b
        .add(
            None,
            result.clone(),
            ExprKind::FunctionCall {
                function: BoundFunction::from_exact_signature(
                    bound.function_id.clone(),
                    selected.overload.clone(),
                    FunctionKind::Scalar,
                    selected.argument_types.clone(),
                    result.clone(),
                ),
                args: Box::new(ids),
            },
        )
        .unwrap();
    b.request(
        call,
        PhysicalCallRequest {
            json_path: None,
            arguments: Box::new([
                novarocks_function_types::FunctionArgument::Value {
                    value_type: source_type.clone(),
                    constant: None,
                },
                novarocks_function_types::FunctionArgument::Value {
                    value_type: field_type,
                    constant: Some(ConstantReference {
                        pool: ConstantPoolId::new(12),
                        ordinal: field.ordinal(),
                    }),
                },
                novarocks_function_types::FunctionArgument::Value {
                    value_type: extra_type.clone(),
                    constant: None,
                },
            ]),
            logical_argument_count: 3,
            expected_result_type: None,
        },
    )
    .unwrap();
    b.definition_control(
        call,
        DefinitionControl {
            shape: ControlShape::NoArguments,
            temporal_sources: None,
        },
    )
    .unwrap();
    b.root(call, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Validate).unwrap();
    let sealed = b
        .seal(
            vec![ExprPort {
                values: Box::new([(ValueId::new(1), source_type.clone())]),
            }],
            &mut w,
        )
        .unwrap();
    let use_id = sealed.root_use_ids()[0];
    let context = sealed.uses()[&use_id].context;
    let parameters = SemanticParameters::try_new([]).unwrap();
    let token = catalog
        .prepare_fresh(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&[None, None, None]),
                function_id: &bound.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                proof_scope: CallProofScope::Region(context.region),
            },
            selected.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &c,
        )
        .unwrap();
    assert_eq!(
        token.call_contract().effects().argument_control,
        ArgumentControl::NoArguments
    );
    let u = sealed
        .finish(
            BTreeMap::from([(
                use_id,
                ExpressionCallClaim {
                    context,
                    effects: token.call_contract().effects().clone(),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            )]),
            &mut w,
        )
        .unwrap();
    w.finish().unwrap();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
    let scope = ScopeLayout::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            source_type.try_to_field("source").unwrap(),
        ])),
        Arc::from([source_type.clone()]),
        Arc::from([ScopeColumn {
            value: ValueId::new(1),
            ordinal: 0,
            ty: source_type,
        }]),
        ValueTypeStorageLifetime::pure(),
        &mut w,
    )
    .unwrap();
    let scopes = [scope];
    let p = compile_expr_set_pure(
        &u,
        EvaluationEnvironment {
            constants: &pools,
            parameters: &parameters,
        },
        ScopeLayouts {
            ports: &scopes,
            all_ports: None,
        },
        novarocks_functions::ConstantValidation::bounded(policy()),
        &catalog,
        &mut w,
    )
    .unwrap();
    w.finish().unwrap();
    assert_eq!(p.definitions().nodes().len(), count);
    assert_eq!(p.types().len(), count);
    assert_eq!(p.control_flow().uses().len(), 1);
    assert!(p.control_flow().uses()[&use_id].arguments.is_empty());
    assert!(p.input(use_id).is_none());
    assert_eq!(p.control_flow().use_reference_count(), 1);
    p
}
