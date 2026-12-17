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

use arrow_array::{Array, ArrayRef, Int32Array};
use arrow_schema::{DataType, Field};
use novarocks_builtin_functions::build_builtin_engine_function_catalog;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueLogicalType,
    ValueTypeStorageLifetime,
};
use std::sync::{Arc, Mutex};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn value_argument(
    data_type: DataType,
    nullable: bool,
    constant: Option<ConstantValue>,
) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::from_legacy_declared_projection(data_type, nullable),
        constant,
    }
}

fn resolve_exact_scalar(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    catalog
        .resolve_bound_trusted(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            &Control,
        )
        .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
}

fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("scalar binding must have a scalar result")
    };
    result
}
fn policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 4_194_304,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 16_777_216,
        max_library_validation_bytes: 16_777_216,
    }
}
fn pool(array: ArrayRef, ty: FunctionValueType) -> ConstantPool {
    ConstantPool::try_new(
        Arc::new(Field::new(
            "constant",
            ty.data_type().clone(),
            ty.nullable(),
        )),
        ty,
        array.to_data(),
        policy(),
        CompilePhase::FunctionSpecialization,
        &Control,
    )
    .unwrap()
}
fn i32(value: i32, nullable: bool) -> ConstantValue {
    pool(
        Arc::new(arrow_array::Int32Array::from(vec![value])),
        FunctionValueType::new(DataType::Int32, nullable),
    )
    .value(0)
    .unwrap()
}
fn argument(value: ConstantValue) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: value.value_type().clone(),
        constant: Some(value),
    }
}
fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

#[test]
fn trino_numeric_declares_supported_missing_and_retired_signatures() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let bind = |name: &str, types: &[DataType]| {
        let arguments = types
            .iter()
            .map(|ty| FunctionArgument::Value {
                value_type: FunctionValueType::new(ty.clone(), false),
                constant: None,
            })
            .collect::<Vec<_>>();
        catalog.resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: arguments.len(),
            },
            &Control,
        )
    };

    for name in ["sinh", "cosh", "tanh"] {
        let binding = bind(name, &[DataType::Float64]);
        assert!(
            matches!(binding, Err(FunctionBindingError::UnavailableImplementation(overload))
            if overload.as_str().starts_with(&format!("builtin.scalar/{name}/")))
        );
        assert_eq!(
            bind(name, &[]).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
    for name in ["bitand", "bit_shift_left", "l2_distance", "degress", "fmod"] {
        assert_eq!(
            bind(name, &[]).unwrap_err(),
            FunctionBindingError::UnknownFunction
        );
    }
    assert_eq!(
        bind("bitwise_left_shift", &[DataType::Int8, DataType::Int64]).unwrap_err(),
        FunctionBindingError::NoMatchingOverload
    );
    for input in [DataType::Utf8, DataType::Boolean] {
        assert_eq!(
            bind("abs", &[input]).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
    let bound = bind("bitwise_and", &[DataType::Int8, DataType::Int16]).unwrap();
    assert!(bound.selected.argument_types.iter().all(|ty| matches!(
        ty,
        FunctionArgumentType::Value(value) if value.data_type() == &DataType::Int64
    )));

    let integers = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
    let bound = bind("euclidean_distance", &[integers.clone(), integers]).unwrap();
    let doubles = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
    assert!(bound.selected.argument_types.iter().all(|ty| matches!(
        ty,
        FunctionArgumentType::Value(value) if value.data_type() == &doubles
    )));
}

#[test]
fn rounding_catalogue_selects_only_trino_numeric_types_and_integer_digits() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let cases = [
        (
            "round",
            DataType::Int16,
            Some(DataType::Int16),
            Some((DataType::Int16, DataType::Int16)),
        ),
        (
            "round",
            DataType::Float32,
            None,
            Some((DataType::Float32, DataType::Float32)),
        ),
        ("round", DataType::Float64, Some(DataType::Int64), None),
        ("round", DataType::Utf8, None, None),
        (
            "round",
            DataType::Null,
            None,
            Some((DataType::Int8, DataType::Int8)),
        ),
        (
            "round",
            DataType::Decimal128(18, 6),
            None,
            Some((DataType::Decimal128(18, 6), DataType::Decimal128(13, 0))),
        ),
        (
            "truncate",
            DataType::Int32,
            Some(DataType::Int16),
            Some((DataType::Decimal128(10, 0), DataType::Decimal128(10, 0))),
        ),
        ("truncate", DataType::Float64, Some(DataType::Int32), None),
        (
            "truncate",
            DataType::Float64,
            None,
            Some((DataType::Float64, DataType::Float64)),
        ),
        (
            "truncate",
            DataType::Null,
            None,
            Some((DataType::Decimal128(1, 0), DataType::Decimal128(1, 0))),
        ),
    ];
    for (name, source, digits, expected) in cases {
        let mut arguments = vec![value_argument(source, true, None)];
        if let Some(digits) = digits {
            arguments.push(value_argument(digits, true, None));
        }
        let request = FunctionBindingRequest {
            expected_result_type: None,
            arguments: &arguments,
            logical_argument_count: arguments.len(),
        };
        let result = catalog.resolve_bound_user(name, FunctionKind::Scalar, request, &Control);
        let Some((formal, expected)) = expected else {
            assert!(matches!(
                result,
                Err(FunctionBindingError::NoMatchingOverload)
            ));
            continue;
        };
        let binding = result.unwrap();
        assert_eq!(
            scalar_result(&binding),
            &FunctionValueType::new(expected, true)
        );
        let mut coerced = vec![value_argument(formal, true, None)];
        if arguments.len() == 2 {
            coerced.push(value_argument(DataType::Int32, true, None));
        }
        let exact_types = coerced
            .iter()
            .map(FunctionArgument::argument_type)
            .collect::<Vec<_>>();
        assert_eq!(
            binding.selected.argument_types.as_ref(),
            exact_types.as_slice()
        );
        let control = &Control;
        if arguments
            .iter()
            .map(FunctionArgument::argument_type)
            .ne(exact_types)
        {
            assert!(matches!(
                catalog.validate_bound(&binding, request, control),
                Err(FunctionBindingError::InvalidBinding(_))
            ));
        }
        let exact_request = FunctionBindingRequest {
            arguments: &coerced,
            ..request
        };
        let finalized = catalog
            .select_exact_overload_observed(
                &binding.function_id,
                binding.kind,
                &binding.selected.overload,
                exact_request,
                control,
            )
            .unwrap();
        assert_eq!(finalized.as_ref(), &binding.selected);
        catalog
            .validate_bound(&binding, exact_request, control)
            .unwrap();
    }
}

#[test]
fn rounding_catalogue_has_one_result_author_and_refuses_forged_frozen_scale() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    for (name, precision) in [("round", 19), ("truncate", 18)] {
        for digits in [2, -1, 128, 256, 258] {
            let arguments = [
                value_argument(DataType::Decimal128(18, 6), false, None),
                value_argument(DataType::Int32, false, Some(i32(digits, false))),
            ];
            let expected_override = FunctionValueType::new(DataType::Int32, false);
            let request = FunctionBindingRequest {
                expected_result_type: Some(&expected_override),
                arguments: &arguments,
                logical_argument_count: 2,
            };
            let mut binding = catalog
                .resolve_bound_user(name, FunctionKind::Scalar, request, &Control)
                .unwrap();
            assert_eq!(
                scalar_result(&binding),
                &FunctionValueType::new(DataType::Decimal128(precision, 6), false)
            );
            catalog.validate_bound(&binding, request, &Control).unwrap();
            binding.selected.result_type = FunctionResultType::Scalar(FunctionValueType::new(
                DataType::Decimal128(precision, 5),
                false,
            ));
            assert!(
                catalog.validate_bound(&binding, request, &Control).is_err(),
                "{name} must refuse a foreign result scale"
            );
        }
    }
}

#[test]
fn abs_exact_bindings_freeze_input_and_result_widths() {
    let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
    for (input, output) in [
        (DataType::Int8, DataType::Int8),
        (DataType::Int16, DataType::Int16),
        (DataType::Int32, DataType::Int32),
        (DataType::Int64, DataType::Int64),
        (DataType::Float32, DataType::Float32),
        (DataType::Float64, DataType::Float64),
        (DataType::Decimal128(18, 3), DataType::Decimal128(18, 3)),
    ] {
        for nullable in [false, true] {
            let source_type =
                FunctionValueType::from_legacy_declared_projection(input.clone(), nullable);
            let arguments = [FunctionArgument::Value {
                value_type: source_type.clone(),
                constant: None,
            }];
            let binding = resolve_exact_scalar(&catalog, "abs", &arguments);
            assert_eq!(scalar_result(&binding).data_type().clone(), output);
            assert_eq!(scalar_result(&binding).nullable(), nullable);
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                &[FunctionArgumentType::Value(source_type)]
            );
            catalog
                .validate_bound(
                    &binding,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &Control,
                )
                .expect("the frozen ABS profile must validate without changing the input type");
        }
    }
}
#[test]
fn abs_exact_binding_rejects_a_stale_promoted_integer_result() {
    let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
    for input in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        let arguments = [value_argument(input.clone(), true, None)];
        let mut binding = resolve_exact_scalar(&catalog, "abs", &arguments);
        binding.selected.result_type = FunctionResultType::Scalar(
            FunctionValueType::from_legacy_declared_projection(DataType::Float64, true),
        );
        assert!(
            catalog
                .validate_bound(
                    &binding,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &Control
                )
                .is_err(),
            "a stale changed-width result must fail exact catalog validation before encoding"
        );
    }
}
#[test]
fn selected_integer_digits_keep_declared_scale_and_the_original_null_constant() {
    let digits = pool(
        Arc::new(Int32Array::from(vec![None, Some(257), Some(2)])),
        FunctionValueType::new(DataType::Int32, true),
    );
    for (name, precision) in [("round", 13), ("truncate", 12)] {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        for value in [
            digits.value(1).unwrap(),
            digits.value(0).unwrap(),
            i32(257, false),
        ] {
            let nullable = value.value_type().nullable();
            let args = [
                FunctionArgument::Value {
                    value_type: FunctionValueType::new(DataType::Decimal128(12, 5), false),
                    constant: None,
                },
                argument(value),
            ];
            let bound = catalog
                .resolve_bound_user(name, FunctionKind::Scalar, request(&args), &Control)
                .unwrap();
            assert_eq!(
                bound.selected.result_type,
                FunctionResultType::Scalar(FunctionValueType::new(
                    DataType::Decimal128(precision, 5),
                    nullable,
                ))
            );
            catalog
                .validate_bound(&bound, request(&args), &Control)
                .unwrap();
        }
    }
    let typed_null = digits.value(0).unwrap();
    assert!(
        typed_null
            .is_null_observed(CompilePhase::FunctionSpecialization, &Control)
            .unwrap()
    );
    assert!(matches!(
        argument(typed_null),
        FunctionArgument::Value {
            constant: Some(_),
            ..
        }
    ));
}

// This finite caller-owned request scope is a real rejecting constructor port;
// it records operation requests and releases them at the final actual hold.
// It does not observe allocator bytes or supply a production policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CreatedRefusal {
    FirstCause,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestEvent {
    Exact(usize, usize),
    Opaque(usize),
}
#[derive(Default)]
struct ScopeFacts {
    requests: Mutex<Vec<RequestEvent>>,
    held: std::sync::atomic::AtomicUsize,
    exits: std::sync::atomic::AtomicUsize,
}
struct RequestLifetime(std::sync::Arc<ScopeFacts>);
impl novarocks_scalar_types::ValueTypeStorageHold for RequestLifetime {}
impl Drop for RequestLifetime {
    fn drop(&mut self) {
        self.0.held.store(0, std::sync::atomic::Ordering::SeqCst);
        self.0
            .exits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
struct RequestScope {
    life: std::sync::Arc<RequestLifetime>,
    stop: Option<usize>,
    limit: usize,
}
impl RequestScope {
    fn new(stop: Option<usize>) -> (std::sync::Arc<ScopeFacts>, Self) {
        let facts = std::sync::Arc::new(ScopeFacts::default());
        let life = std::sync::Arc::new(RequestLifetime(facts.clone()));
        (
            facts,
            Self {
                life,
                stop,
                limit: 65536,
            },
        )
    }
    fn admit(&mut self, event: RequestEvent, bytes: usize) -> Result<(), CreatedRefusal> {
        let mut requests = self.life.0.requests.lock().unwrap();
        requests.push(event);
        if self.stop == Some(requests.len()) {
            return Err(CreatedRefusal::FirstCause);
        }
        let held = self.life.0.held.load(std::sync::atomic::Ordering::SeqCst);
        let next = held
            .checked_add(bytes)
            .filter(|value| *value <= self.limit)
            .ok_or(CreatedRefusal::FirstCause)?;
        self.life
            .0
            .held
            .store(next, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
impl novarocks_scalar_types::ValueSchemaCreationScope<CreatedRefusal> for RequestScope {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        ValueTypeStorageLifetime::held(self.life.clone())
    }
    fn request_layout(&mut self, layout: std::alloc::Layout) -> Result<(), CreatedRefusal> {
        self.admit(
            RequestEvent::Exact(layout.size(), layout.align()),
            layout.size(),
        )
    }
    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), CreatedRefusal> {
        self.admit(RequestEvent::Opaque(bytes), bytes)
    }
}
fn validate_with_scope(
    catalog: &EngineFunctionCatalog,
    bound: &ResolvedFunctionBinding,
    args: &[FunctionArgument],
    scope: &mut RequestScope,
    control: &dyn PureCompileControl,
) -> Result<(), FunctionBindingCreationFailure<CreatedRefusal>> {
    catalog.validate_frozen_selection_with_creator_in(
        &bound.function_id,
        bound.kind,
        &bound.selected,
        request(args),
        scope,
        control,
    )
}
#[test]
fn round_created_validation_preserves_declared_scale_and_real_wrapper_loan() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let args = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Decimal128(18, 6), false),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int32, false),
            constant: Some(i32(2, false)),
        },
    ];
    for (name, precision) in [("round", 19), ("truncate", 18)] {
        let bound = catalog
            .resolve_bound_user(name, FunctionKind::Scalar, request(&args), &Control)
            .unwrap();
        let (facts, mut scope) = RequestScope::new(None);
        validate_with_scope(&catalog, &bound, &args, &mut scope, &Control).unwrap();
        let FunctionResultType::Scalar(result) = &bound.selected.result_type else {
            panic!("scalar result")
        };
        assert_eq!(result.data_type(), &DataType::Decimal128(precision, 6));
        assert!(!result.nullable());
        let mut stale = bound.clone();
        stale.selected.result_type = FunctionResultType::Scalar(FunctionValueType::new(
            DataType::Decimal128(precision, 2),
            false,
        ));
        assert!(matches!(
            validate_with_scope(&catalog, &stale, &args, &mut scope, &Control),
            Err(FunctionBindingCreationFailure::Binding(
                FunctionBindingError::InvalidBinding(_)
            ))
        ));
        drop(scope);
        assert_eq!(facts.held.load(std::sync::atomic::Ordering::SeqCst), 0);
        let (facts, mut scope) = RequestScope::new(Some(1));
        let control = Control;
        assert!(matches!(
            validate_with_scope(&catalog, &bound, &args, &mut scope, &control),
            Err(FunctionBindingCreationFailure::Creator(
                CreatedRefusal::FirstCause
            ))
        ));
        assert_eq!(facts.requests.lock().unwrap().len(), 1);
        drop(scope);
        assert_eq!(facts.held.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}

#[test]
fn largeint_uuid_and_plain_fixed_storage_do_not_bind_numeric_signatures() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let bare = FunctionValueType::new(DataType::FixedSizeBinary(16), true);
    let uuid = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    let large = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let argument = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    for ty in [bare.clone(), uuid.clone(), large.clone()] {
        for nullable in [true, false] {
            let args = [argument(ty.with_nullable(nullable).unwrap())];
            assert_eq!(
                catalog
                    .resolve_bound_user("abs", FunctionKind::Scalar, request(&args), &Control)
                    .unwrap_err(),
                FunctionBindingError::NoMatchingOverload
            );
        }
    }
    for other in [bare, uuid, FunctionValueType::new(DataType::Int64, true)] {
        let args = [argument(large.clone()), argument(other)];
        assert_eq!(
            catalog
                .resolve_bound_user(
                    "bitwise_and",
                    FunctionKind::Scalar,
                    request(&args),
                    &Control
                )
                .unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
}

#[test]
fn classification_selects_exact_decimal_integer_and_floating_domains() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    use DataType::*;
    for name in ["is_nan", "is_finite", "is_infinite"] {
        for (ty, formal) in [
            (Int8, Int64),
            (Int32, Int64),
            (Int64, Int64),
            (Decimal128(10, 2), Decimal128(10, 2)),
            (Decimal128(38, 2), Decimal128(38, 2)),
            (
                Float32,
                if name == "is_infinite" {
                    Float64
                } else {
                    Float32
                },
            ),
            (Float64, Float64),
        ] {
            let args = [value_argument(ty.clone(), true, None)];
            let bound = catalog
                .resolve_bound_user(name, FunctionKind::Scalar, request(&args), &Control)
                .unwrap();
            assert!(
                matches!(&bound.selected.argument_types[0],FunctionArgumentType::Value(v) if v.data_type() == &formal),
                "{name} {ty:?}: {bound:?}"
            );
            assert_eq!(scalar_result(&bound).data_type(), &Boolean);
            assert!(scalar_result(&bound).nullable());
        }
    }
}
