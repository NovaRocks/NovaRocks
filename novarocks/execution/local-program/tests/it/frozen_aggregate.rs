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

use novarocks_functions::{FunctionBindingSelection, FunctionResultType};
use novarocks_local_program::*;
use novarocks_scalar_types::{FunctionId, ValueTypeStorageLifetime};
use std::sync::Arc;

use arrow_schema::DataType;
use novarocks_functions::{AggregateBindingSelection, FunctionArgumentType};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, AggregateStateFormatId, FunctionArgumentTypes,
    FunctionOverloadId, FunctionValueType, ValueLogicalType, ValueTypeError,
};
fn selected(logical: ValueLogicalType) -> FunctionBindingSelection {
    let input =
        FunctionValueType::try_with_logical_type(DataType::LargeBinary, false, logical).unwrap();
    let state = FunctionValueType::new(DataType::Int64, false);
    FunctionBindingSelection {
        overload: FunctionOverloadId::try_new("test/aggregate/large-binary/v1").unwrap(),
        argument_types: FunctionArgumentTypes::from_pure_boxed(
            vec![FunctionArgumentType::Value(input.clone())].into_boxed_slice(),
        ),
        result_type: FunctionResultType::Scalar(input),
        aggregate: Some(AggregateBindingSelection {
            state_argument_contract: AggregateStateArgumentContract::ExactSignature,
            intermediate_type: state,
            state_format: AggregateStateFormatId::try_new("test/aggregate/state/v1").unwrap(),
        }),
    }
}
fn frozen() -> FrozenAggregateSelection {
    FrozenAggregateSelection::try_new(
        FunctionId::try_new("test/aggregate/v1").unwrap(),
        Arc::new(selected(ValueLogicalType::Json)),
        1,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap()
}
#[test]
fn complete_selection_refuses_same_carrier_nominal_and_nullable_drift() {
    let source = frozen();
    let mut expected = selected(ValueLogicalType::Physical);
    assert!(
        !source
            .matches_selection_observed::<ValueTypeError>(
                source.function_id(),
                &expected,
                1,
                || Ok(())
            )
            .unwrap()
    );
    expected = selected(ValueLogicalType::Json);
    let FunctionArgumentType::Value(input) = &expected.argument_types[0] else {
        panic!("value input")
    };
    // Publish an independently authored corrupted fixture; immutable
    // selected facts are never edited through their shared backing.
    expected.argument_types = FunctionArgumentTypes::from_pure_boxed(
        vec![FunctionArgumentType::Value(
            input.with_nullable(true).unwrap(),
        )]
        .into_boxed_slice(),
    );
    assert!(
        !source
            .matches_selection_observed::<ValueTypeError>(
                source.function_id(),
                &expected,
                1,
                || Ok(())
            )
            .unwrap()
    );
    let mut expected = selected(ValueLogicalType::Json);
    expected.aggregate.as_mut().unwrap().state_argument_contract =
        AggregateStateArgumentContract::ValueRootNullabilityIndependent;
    assert!(
        !source
            .matches_selection_observed::<ValueTypeError>(
                source.function_id(),
                &expected,
                1,
                || Ok(())
            )
            .unwrap()
    );
}
#[derive(Debug, Eq, PartialEq)]
enum Failure {
    Refused(usize),
    Type,
}
impl From<ValueTypeError> for Failure {
    fn from(_: ValueTypeError) -> Self {
        Self::Type
    }
}
#[test]
fn complete_selection_preserves_every_original_observer_refusal() {
    let source = frozen();
    let expected = selected(ValueLogicalType::Json);
    let mut visits = 0;
    assert!(
        source
            .matches_selection_observed::<Failure>(source.function_id(), &expected, 1, || {
                visits += 1;
                Ok(())
            })
            .unwrap()
    );
    for refused in 1..=visits {
        let mut at = 0;
        let result = source.matches_selection_observed::<Failure>(
            source.function_id(),
            &expected,
            1,
            || {
                at += 1;
                if at == refused {
                    Err(Failure::Refused(at))
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(result, Err(Failure::Refused(refused)));
        assert_eq!(at, refused);
    }
}
#[test]
fn complete_selection_holds_the_actual_creator_until_last_arc() {
    struct Hold(Arc<std::sync::atomic::AtomicBool>);
    impl novarocks_scalar_types::ValueTypeStorageHold for Hold {}
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let owner = Arc::new(
        FrozenAggregateSelection::try_new(
            FunctionId::try_new("test/aggregate/v1").unwrap(),
            Arc::new(selected(ValueLogicalType::Json)),
            1,
            ValueTypeStorageLifetime::held(Arc::new(Hold(dropped.clone()))),
        )
        .unwrap(),
    );
    let retained = owner.clone();
    drop(owner);
    assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
    drop(retained);
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
}
