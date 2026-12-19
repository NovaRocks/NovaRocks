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

//! Check internal aggregate state signatures and the distinct collection carrier predicates.

use super::*;
use novarocks_scalar_types::{AggregateStateArgumentContract, FunctionArgumentType};
use std::sync::Arc;

fn binding(ty: crate::ValueType) -> crate::AggregateBinding {
    crate::AggregateBinding {
        function: crate::BoundFunction {
            function_id: novarocks_scalar_types::FunctionId::try_new("test/state-argument-owner")
                .unwrap(),
            overload: novarocks_scalar_types::FunctionOverloadId::try_new("domain-v1").unwrap(),
            kind: novarocks_scalar_types::FunctionKind::Aggregate,
            argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                FunctionArgumentType::Value(ty),
            ])),
            result_type: crate::ValueType::new(arrow_schema::DataType::Int64, false),
            legacy_metadata: Some(crate::LegacyBindingMetadata {
                volatility: novarocks_scalar_types::FunctionVolatility::Immutable,
                argument_evaluation: novarocks_scalar_types::FunctionArgumentEvaluation::Eager,
                failure_behavior: novarocks_scalar_types::FunctionFailureBehavior::Propagate,
                intrinsic_row_error:
                    novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
                semantic_parameters: Box::default(),
            }),
        },
        phase: crate::AggregatePhase::Final,
        logical_argument_count: 1,
        merge_state: Some(crate::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract:
                AggregateStateArgumentContract::ValueRootNullabilityIndependent,
            intermediate_type: crate::ValueType::new(arrow_schema::DataType::Int64, false),
            state_format: novarocks_scalar_types::AggregateStateFormatId::try_new(
                "test/domain-state-v1",
            )
            .unwrap(),
        }),
    }
}
fn matches(a: &crate::AggregateBinding, b: &crate::AggregateBinding) -> bool {
    let mut work = super::super::plain_validation_work();
    aggregate_bindings_match_observed(a, b, &mut work).unwrap()
}
fn argument(binding: &crate::AggregateBinding) -> &crate::ValueType {
    let FunctionArgumentType::Value(value) = &binding.function.argument_types[0] else {
        unreachable!()
    };
    value
}
fn set_argument(binding: &mut crate::AggregateBinding, value: crate::ValueType) {
    let mut arguments = binding.function.argument_types.to_vec();
    arguments[0] = FunctionArgumentType::Value(value);
    binding.function.argument_types =
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(arguments.into_boxed_slice());
}

#[test]
fn state_contract_only_relaxes_logical_value_root_nullability() {
    let a = binding(crate::ValueType::new(
        arrow_schema::DataType::LargeBinary,
        false,
    ));
    let mut b = a.clone();
    let nullable = argument(&b).with_nullable(true).unwrap();
    set_argument(&mut b, nullable);
    assert!(matches(&a, &b));
    assert!(!a.function.signature_matches(&b.function));
    let wide = binding(crate::ValueType::new(arrow_schema::DataType::Binary, false));
    assert!(
        !matches(&a, &wide),
        "root-null admission does not rewrite physical offset width"
    );
    let mut exact_a = a.clone();
    let mut exact_b = b.clone();
    exact_a
        .merge_state
        .as_mut()
        .unwrap()
        .state_argument_contract = AggregateStateArgumentContract::ExactSignature;
    exact_b
        .merge_state
        .as_mut()
        .unwrap()
        .state_argument_contract = AggregateStateArgumentContract::ExactSignature;
    assert!(!matches(&exact_a, &exact_b));
    assert!(!matches(&a, &exact_b));
    let mut nominal = b.clone();
    set_argument(
        &mut nominal,
        crate::ValueType::try_with_logical_type(
            arrow_schema::DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Json,
        )
        .unwrap(),
    );
    assert!(!matches(&a, &nominal));
    let mut order_a = a.clone();
    let mut order_b = b.clone();
    order_a.function.argument_types =
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
            a.function.argument_types[0].clone(),
            a.function.argument_types[0].clone(),
        ]));
    order_b.function.argument_types =
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
            b.function.argument_types[0].clone(),
            b.function.argument_types[0].clone(),
        ]));
    assert!(!matches(&order_a, &order_b));
    let lambda = |nullable| FunctionArgumentType::Lambda {
        parameter_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
            crate::ValueType::new(arrow_schema::DataType::LargeBinary, nullable),
        ])),
        result_type: crate::ValueType::new(arrow_schema::DataType::LargeBinary, false),
    };
    let mut lambda_a = a.clone();
    let mut lambda_b = a.clone();
    lambda_a.function.argument_types =
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([lambda(false)]));
    lambda_b.function.argument_types =
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([lambda(true)]));
    assert!(!matches(&lambda_a, &lambda_b));
    for mutation in 0..6 {
        let mut changed = b.clone();
        match mutation {
            0 => {
                changed.merge_state.as_mut().unwrap().state_format =
                    novarocks_scalar_types::AggregateStateFormatId::try_new("test/other-state-v1")
                        .unwrap()
            }
            1 => {
                changed.merge_state.as_mut().unwrap().intermediate_type = changed
                    .merge_state
                    .as_ref()
                    .unwrap()
                    .intermediate_type
                    .with_nullable(true)
                    .unwrap()
            }
            2 => {
                changed.function.result_type =
                    changed.function.result_type.with_nullable(true).unwrap()
            }
            3 => changed.logical_argument_count = 0,
            4 => {
                changed.merge_state.as_mut().unwrap().state_format =
                    novarocks_scalar_types::AggregateStateFormatId::try_new("test/other-format")
                        .unwrap()
            }
            5 => {
                changed.function.overload =
                    novarocks_scalar_types::FunctionOverloadId::try_new("other-v1").unwrap()
            }
            _ => unreachable!(),
        }
        assert!(!matches(&a, &changed), "mutation {mutation}");
    }
}

#[test]
fn state_contract_preserves_nested_semantics_and_field_metadata() {
    use arrow_schema::{DataType, Field};
    let fields: Vec<_> = (0..320)
        .map(|index| {
            Arc::new(
                Field::new(format!("field_{index}"), DataType::Utf8, false).with_metadata(
                    std::collections::HashMap::<String, String>::from([(
                        "provider.id".to_owned(),
                        index.to_string(),
                    )]),
                ),
            )
        })
        .collect();
    let a = binding(crate::ValueType::new(
        DataType::Struct(fields.clone().into()),
        false,
    ));
    let mut b = a.clone();
    let nullable = argument(&b).with_nullable(true).unwrap();
    set_argument(&mut b, nullable);
    assert!(matches(&a, &b));
    for (index, field) in fields.iter().enumerate() {
        for mutation in 0..2 {
            let mut changed = fields.clone();
            changed[index] = Arc::new(match mutation {
                0 => field.as_ref().clone().with_nullable(true),
                1 => field
                    .as_ref()
                    .clone()
                    .with_metadata(std::collections::HashMap::<String, String>::from([(
                        "provider.id".to_owned(),
                        "foreign".to_owned(),
                    )])),
                _ => unreachable!(),
            });
            let mut wrong = b.clone();
            set_argument(
                &mut wrong,
                crate::ValueType::new(DataType::Struct(changed.into()), true),
            );
            assert_eq!(
                matches(&a, &wrong),
                mutation == 1,
                "field {index}, mutation {mutation}"
            );
        }
    }
}

#[test]
fn state_contract_preserves_nested_nominal_domain_when_carriers_are_identical() {
    use arrow_schema::{DataType, Field};
    use novarocks_scalar_types::{
        ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let layout = DataType::Struct(
        vec![Arc::new(Field::new(
            "payload",
            DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
            false,
        ))]
        .into(),
    );
    let plain = crate::ValueType::new(layout.clone(), false);
    let storage = ValueTypeStorageLifetime::pure();
    let child = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(child), false, storage.clone()).unwrap();
    let value = ValueTypeRef::try_new(
        ValueKind::Struct(
            vec![ValueField::new("payload", list, storage.clone())].into_boxed_slice(),
        ),
        false,
        storage.clone(),
    )
    .unwrap();
    let nominal =
        crate::ValueType::try_from_value(value, ValueLayout::try_new(&layout, storage).unwrap())
            .unwrap();
    assert_eq!(plain.data_type(), nominal.data_type());
    assert_eq!(plain.logical_type(), nominal.logical_type());
    assert!(!matches(&binding(plain), &binding(nominal.clone())));
    assert!(matches(
        &binding(nominal.clone()),
        &binding(nominal.with_nullable(true).unwrap())
    ));
}

#[test]
fn special_string_map_profile_cannot_accept_nested_json_by_arrow_shape() {
    use arrow_schema::{DataType, Field};
    use novarocks_scalar_types::{
        ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let storage = ValueTypeStorageLifetime::pure();
    let layout = |value_type| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", value_type, false),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    };
    let binding = |kind, carrier| {
        let semantic = ValueTypeRef::try_new(
            ValueKind::Map {
                key: ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap(),
                value: ValueTypeRef::try_new(kind, false, storage.clone()).unwrap(),
            },
            false,
            storage.clone(),
        )
        .unwrap();
        crate::ValueType::try_from_value(
            semantic,
            ValueLayout::try_new(&layout(carrier), storage.clone()).unwrap(),
        )
        .unwrap()
    };
    let nominal = binding(
        ValueKind::Nominal(ValueLogicalType::Json),
        DataType::LargeBinary,
    );
    let constrained = binding(
        ValueKind::BoundedCharacter(
            novarocks_scalar_types::CharacterType::new(
                novarocks_scalar_types::CharacterKind::Varchar,
                7,
            )
            .unwrap(),
        ),
        DataType::Utf8,
    );
    let constant = crate::UnpivotConstant::Utf8Map(crate::ConstantReference {
        pool: crate::ConstantPoolId::new(0),
        ordinal: 0,
    });
    let text_map = crate::ValueType::new(layout(DataType::Utf8), false);
    assert!(super::super::node::unpivot_collection_binding_matches(
        &constant, &text_map
    ));
    assert!(super::super::node::unpivot_collection_carrier_matches(
        &constant,
        constrained.data_type()
    ));
    assert!(!super::super::node::unpivot_collection_binding_matches(
        &constant,
        &constrained
    ));
    assert!(!super::super::node::unpivot_collection_carrier_matches(
        &constant,
        nominal.data_type()
    ));
    assert!(!super::super::node::unpivot_collection_binding_matches(
        &constant, &nominal
    ));
}

#[test]
fn variant_count_distinct_state_binding_cannot_cross_a_shared_binary_carrier() {
    use arrow_schema::DataType;
    use novarocks_scalar_types::{AggregateStateFormatId, FunctionOverloadId, ValueLogicalType};

    let mut variant = binding(
        crate::ValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Variant,
        )
        .unwrap(),
    );
    variant.function.overload =
        FunctionOverloadId::try_new("builtin.aggregate/multi_distinct_count/(variant-key...)->i64")
            .unwrap();
    let state = variant.merge_state.as_mut().unwrap();
    state.intermediate_type = crate::ValueType::new(DataType::Binary, false);
    state.state_argument_contract = AggregateStateArgumentContract::ExactSignature;
    state.state_format =
        AggregateStateFormatId::try_new("novarocks/multi_distinct_count/variant-key-state-v1")
            .unwrap();
    assert!(matches(&variant, &variant.clone()));

    let mut foreign_format = variant.clone();
    foreign_format.merge_state.as_mut().unwrap().state_format =
        AggregateStateFormatId::try_new("novarocks/multi_distinct_count/state-v1").unwrap();
    assert!(!matches(&variant, &foreign_format));

    let mut foreign_overload = variant.clone();
    foreign_overload.function.overload =
        FunctionOverloadId::try_new("builtin.aggregate/multi_distinct_count/(any...)->i64")
            .unwrap();
    assert!(!matches(&variant, &foreign_overload));

    let mut foreign_source = variant.clone();
    set_argument(
        &mut foreign_source,
        crate::ValueType::new(DataType::LargeBinary, true),
    );
    assert!(!matches(&variant, &foreign_source));
}

fn shared_state_type(depth: usize, leaf_nullable: bool) -> crate::ValueType {
    use arrow_schema::{DataType, Field};
    use novarocks_scalar_types::{
        ValueField, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let storage = ValueTypeStorageLifetime::pure();
    let mut layout = DataType::Int64;
    let mut value = ValueTypeRef::try_new(
        ValueKind::Scalar(layout.clone()),
        leaf_nullable,
        storage.clone(),
    )
    .unwrap();
    for _ in 0..depth {
        let mut children = Vec::new();
        let mut fields = Vec::new();
        for name in ["left", "right"] {
            fields.push(Arc::new(Field::new(name, layout.clone(), value.nullable())));
            children.push(ValueField::new(name, value.clone(), storage.clone()));
        }
        value = ValueTypeRef::try_new(
            ValueKind::Struct(children.into_boxed_slice()),
            false,
            storage.clone(),
        )
        .unwrap();
        layout = DataType::Struct(fields.into());
    }
    crate::ValueType::try_from_value(
        value,
        ValueLayout::try_from_normalized_arrow(layout, storage).unwrap(),
    )
    .unwrap()
}

#[test]
fn independent_shared_signatures_preserve_nested_nullability_and_first_refusal() {
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Stop(CompileControlError, AtomicBool);
    impl PureCompileControl for Stop {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(!self.1.load(Ordering::Relaxed));
            if units == 0 {
                return Ok(());
            }
            self.1.store(true, Ordering::Relaxed);
            Err(self.0.clone())
        }
    }
    let a = binding(shared_state_type(8, false));
    let b = binding(shared_state_type(8, false));
    let different = binding(shared_state_type(8, true));
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let stop = Stop(failure.clone(), AtomicBool::new(false));
        let mut work = CompileCheckpoints::try_new(&stop, CompilePhase::Validate).unwrap();
        assert_eq!(
            aggregate_bindings_match_observed(&a, &b, &mut work),
            Err(failure)
        );
        assert!(matches(&a, &b));
        assert!(!matches(&a, &different));
    }
}
