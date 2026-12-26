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

use crate::catalogue::builtin_engine_function_catalog;
use arrow_schema::DataType;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueLogicalType,
};
struct Compile;
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn input(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

#[test]
fn qdigest_nine_builders_bind_to_one_parametric_merge_and_retain_order_channels() {
    let catalog = builtin_engine_function_catalog();
    let mut keys = std::collections::HashSet::new();
    let mut merges = std::collections::HashSet::new();
    for (first, domain) in [
        (DataType::Int64, ValueLogicalType::QDigestBigint),
        (DataType::Float32, ValueLogicalType::QDigestReal),
        (DataType::Float64, ValueLogicalType::QDigestDouble),
    ] {
        let digest =
            FunctionValueType::try_with_logical_type(DataType::Binary, true, domain).unwrap();
        let columns = [first, DataType::Int64, DataType::Float64]
            .map(|ty| input(FunctionValueType::new(ty, true)));
        for (name, args) in [
            ("qdigest_agg", columns[..1].to_vec()),
            ("qdigest_agg", columns[..2].to_vec()),
            ("qdigest_agg", columns.to_vec()),
            ("merge", vec![input(digest.clone())]),
        ] {
            let arity = args.len();
            let mut ordered = args.clone();
            let order_types =
                [DataType::Utf8View, DataType::Float64].map(|ty| FunctionValueType::new(ty, true));
            ordered.extend(order_types.iter().cloned().map(input));
            for arguments in [&args, &ordered] {
                let request = FunctionBindingRequest {
                    arguments,
                    logical_argument_count: arity,
                    expected_result_type: None,
                };
                let bound = catalog
                    .resolve_bound_user(name, FunctionKind::Aggregate, request, &Compile)
                    .unwrap();
                let selected = &bound.selected;
                assert_eq!(
                    selected.result_type,
                    FunctionResultType::Scalar(digest.clone())
                );
                assert_eq!(selected.aggregate.is_none(), arguments.len() > arity);
                if arguments.len() > arity {
                    assert_eq!(
                        &selected.argument_types.as_ref()[arity..],
                        &order_types.clone().map(FunctionArgumentType::Value),
                    );
                }
                if name == "merge" {
                    merges.insert(selected.overload.clone());
                } else {
                    keys.insert(selected.overload.clone());
                }
                let exact = catalog
                    .resolve_bound_trusted_at_overload(
                        &bound.function_id,
                        bound.kind,
                        &selected.overload,
                        request,
                        &Compile,
                    )
                    .unwrap();
                assert_eq!(exact.selected, *selected);
                let installed = catalog
                    .pure_overload_declaration_observed(
                        &bound.function_id,
                        bound.kind,
                        &selected.overload,
                        &Compile,
                    )
                    .unwrap();
                assert_eq!(
                    installed.implementation().abi,
                    PureKernelAbi::AggregateWindowV1
                );
                for distinct in [false, true] {
                    let lifecycle = PureCallLifecycle::AggregateWindow {
                        distinct,
                        ordered: arguments.len() > arity,
                    };
                    assert_eq!(
                        installed
                            .admit_selected_lifecycle_observed(selected, arity, lifecycle, &Compile)
                            .is_ok(),
                        !distinct || name != "merge",
                        "{name} {domain:?} {arity} {lifecycle:?}"
                    );
                }
            }
        }
    }
    assert_eq!(keys.len(), 9);
    assert_eq!(merges.len(), 1);
}

#[test]
fn qdigest_overloads_reject_time_on_the_bigint_carrier_during_replay() {
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let catalog = builtin_engine_function_catalog();
    let storage = ValueTypeStorageLifetime::pure();
    let clock = TemporalType::Time(TemporalPrecision::DEFAULT);
    assert_eq!(clock.carrier(), DataType::Int64);
    let time = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(clock), true, storage.clone()).unwrap(),
        ValueLayout::try_new(&DataType::Int64, storage).unwrap(),
    )
    .unwrap();
    let valid = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, true),
        constant: None,
    }];
    let invalid = [FunctionArgument::Value {
        value_type: time,
        constant: None,
    }];
    let request = FunctionBindingRequest {
        arguments: &valid,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let bound = catalog
        .resolve_bound_user("qdigest_agg", FunctionKind::Aggregate, request, &Compile)
        .unwrap();
    let bad = FunctionBindingRequest {
        arguments: &invalid,
        ..request
    };
    assert!(
        catalog
            .resolve_bound_user("qdigest_agg", FunctionKind::Aggregate, bad, &Compile)
            .is_err()
    );
    assert!(
        catalog
            .resolve_bound_trusted_at_overload(
                &bound.function_id,
                bound.kind,
                &bound.selected.overload,
                bad,
                &Compile
            )
            .is_err()
    );
}

#[test]
fn tdigest_selected_overloads_keep_their_merge_domains_and_ignore_ordering() {
    let catalog = builtin_engine_function_catalog();
    let double = FunctionValueType::new(DataType::Float64, true);
    let sketch =
        |domain| FunctionValueType::try_with_logical_type(DataType::Binary, true, domain).unwrap();
    let digest = sketch(ValueLogicalType::TDigest);
    let mut ids = std::collections::HashSet::new();
    for (name, args) in [
        ("tdigest_agg", vec![input(double.clone())]),
        ("tdigest_agg", vec![input(double.clone()), input(double)]),
        ("merge", vec![input(digest.clone())]),
    ] {
        let arity = args.len();
        let request = FunctionBindingRequest {
            arguments: &args,
            logical_argument_count: arity,
            expected_result_type: None,
        };
        let bound = catalog
            .resolve_bound_user(name, FunctionKind::Aggregate, request, &Compile)
            .unwrap();
        let selected = &bound.selected;
        assert!(ids.insert(selected.overload.clone()));
        assert_eq!(
            selected.result_type,
            FunctionResultType::Scalar(digest.clone())
        );
        let exact = catalog
            .resolve_bound_trusted_at_overload(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                request,
                &Compile,
            )
            .unwrap();
        assert_eq!(exact.selected, *selected);
        let installed = catalog
            .pure_overload_declaration_observed(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                &Compile,
            )
            .unwrap();
        assert_eq!(
            installed.implementation().abi,
            PureKernelAbi::AggregateWindowV1
        );
        for distinct in [false, true] {
            let lifecycle = PureCallLifecycle::AggregateWindow {
                distinct,
                ordered: false,
            };
            assert_eq!(
                installed
                    .admit_selected_lifecycle_observed(selected, arity, lifecycle, &Compile)
                    .is_ok(),
                !distinct || name != "merge"
            );
        }
        if name == "merge" {
            for other in [
                ValueLogicalType::HyperLogLog,
                ValueLogicalType::QDigestDouble,
            ] {
                let wrong = [input(sketch(other))];
                let forged = FunctionBindingRequest {
                    arguments: &wrong,
                    ..request
                };
                assert!(
                    catalog
                        .resolve_bound_trusted_at_overload(
                            &bound.function_id,
                            bound.kind,
                            &selected.overload,
                            forged,
                            &Compile
                        )
                        .is_err()
                );
            }
        }
    }
}
