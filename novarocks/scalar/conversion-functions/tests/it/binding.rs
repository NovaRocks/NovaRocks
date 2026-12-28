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
use novarocks_functions::value_conversion::SketchDomain;
use novarocks_functions::{FunctionFailureBehavior, FunctionVisibility, testkit::check_compile};
use novarocks_scalar_types::{ArgumentControl, FunctionArgumentTypes, FunctionNullBehavior};

fn nominal(carrier: DataType, domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap()
}

const SKETCHES: [(SketchDomain, ValueLogicalType); 6] = [
    (SketchDomain::HyperLogLog, ValueLogicalType::HyperLogLog),
    (SketchDomain::QDigestBigint, ValueLogicalType::QDigestBigint),
    (SketchDomain::QDigestReal, ValueLogicalType::QDigestReal),
    (SketchDomain::QDigestDouble, ValueLogicalType::QDigestDouble),
    (SketchDomain::TDigest, ValueLogicalType::TDigest),
    (SketchDomain::SetDigest, ValueLogicalType::SetDigest),
];

#[test]
fn one_hidden_definition_declares_every_automatic_and_explicit_purpose() {
    let catalog = catalog();
    let metadata = catalog.metadata();
    let [definition] = metadata.definitions() else {
        panic!("one conversion definition")
    };
    assert_eq!(definition.visibility(), FunctionVisibility::Hidden);
    let declaration = definition.binding_declaration().unwrap();
    declaration.validate_complete_effects().unwrap();
    let overloads = declaration.overloads();
    let binary = ty(DataType::Binary);
    let decimal = ty(DataType::Decimal128(20, 1));
    let wide = ty(DataType::Decimal256(41, 2));
    let signed = ty(DataType::Int64);
    let double = ty(DataType::Float64);
    let text = ty(DataType::Utf8);
    let short = clock(T::Timestamp(P::MICROSECONDS));
    let long = clock(T::Timestamp(P::NANOSECONDS));
    let zone = clock(T::TimestampWithTimeZone(P::NANOSECONDS));
    let time = clock(T::TimeWithTimeZone(P::WHOLE_SECONDS));
    let large = large_type();
    let mut samples = vec![
        (
            OpaqueBinary,
            nominal(DataType::Binary, ValueLogicalType::Percentile),
            ty(DataType::Binary),
        ),
        (SignedLargeInt, signed.clone(), large.clone()),
        (BooleanLargeInt, ty(DataType::Boolean), large.clone()),
        (Decimal128LargeInt, decimal.clone(), large.clone()),
        (Decimal256LargeInt, wide.clone(), large.clone()),
        (Float32LargeInt, ty(DataType::Float32), large.clone()),
        (Float64LargeInt, double.clone(), large.clone()),
        (LargeIntSigned, large.clone(), signed),
        (LargeIntDecimal, large.clone(), wide),
        (LargeIntFloat, large.clone(), double.clone()),
        (LargeIntText, large.clone(), text.clone()),
        (TextLargeInt, text.clone(), large.clone()),
        (NullLift, ty(DataType::Null), large),
        (Temporal, text.clone(), short.clone()),
        (TemporalWiden, short.clone(), long),
        (TemporalZone, text.clone(), zone.clone()),
        (TemporalClock, text.clone(), time.clone()),
        (TryTemporal, text.clone(), short),
        (TryTemporalZone, text.clone(), zone),
        (
            TextJsonPath,
            text.clone(),
            nominal(DataType::LargeBinary, ValueLogicalType::JsonPath),
        ),
        (
            TryTextJsonPath,
            text.clone(),
            nominal(DataType::LargeBinary, ValueLogicalType::JsonPath),
        ),
        (TryTemporalClock, text, time),
        (ArrayCommon, decimal.clone(), double.clone()),
        (
            TemporalWriteAssignment,
            nested::map_type(T::Timestamp(P::PICOSECONDS)),
            nested::map_type(T::Timestamp(P::MICROSECONDS)),
        ),
        (OperatorDecimalFloat, decimal, double),
    ];
    for (domain, ty) in SKETCHES {
        let sketch = nominal(DataType::Binary, ty);
        samples.extend([
            (BinaryToSketch(domain), binary.clone(), sketch.clone()),
            (TryBinaryToSketch(domain), binary.clone(), sketch.clone()),
            (SketchToBinary(domain), sketch.clone(), binary.clone()),
            (TrySketchToBinary(domain), sketch, binary.clone()),
        ]);
    }
    for op in [SetDigestToHll, TrySetDigestToHll] {
        samples.push((
            op,
            nominal(DataType::Binary, ValueLogicalType::SetDigest),
            nominal(DataType::Binary, ValueLogicalType::HyperLogLog),
        ));
    }
    assert_eq!(overloads.len(), samples.len());
    for (op, source, target) in samples {
        let pattern = ExactPattern::Conversion(op);
        let id = pattern.identity().unwrap();
        let overload = overloads.iter().find(|item| item.identity == id).unwrap();
        let effects = overload.effects.as_ref().unwrap();
        assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
        assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
        assert_eq!(effects.environment_dependencies.as_ref(), op.dependencies());
        let is_try = matches!(
            op,
            TryTextJsonPath
                | TryTemporal
                | TryTemporalZone
                | TryTemporalClock
                | TryBinaryToSketch(_)
                | TrySketchToBinary(_)
                | TrySetDigestToHll
        );
        assert_eq!(
            effects.failure_behavior,
            if is_try {
                FunctionFailureBehavior::ReturnsNull
            } else {
                FunctionFailureBehavior::Propagate
            }
        );
        let args = argument(&source);
        let control = CompileRecorder::new(None);
        assert!(
            metadata
                .resolve_bound_user(
                    NAME,
                    FunctionKind::Scalar,
                    request(&args, &target),
                    &control
                )
                .is_err()
        );
        let automatic = metadata.resolve_bound_trusted(
            NAME,
            FunctionKind::Scalar,
            request(&args, &target),
            &control,
        );
        let expected = match op {
            ArrayCommon
            | TemporalWriteAssignment
            | OperatorDecimalFloat
            | BinaryToSketch(_)
            | TryBinaryToSketch(_)
            | SketchToBinary(_)
            | TrySketchToBinary(_)
            | SetDigestToHll
            | TrySetDigestToHll => None,
            TryTextJsonPath => Some(TextJsonPath),
            TryTemporal => Some(Temporal),
            TryTemporalZone => Some(TemporalZone),
            TryTemporalClock => Some(TemporalClock),
            other => Some(other),
        };
        assert_eq!(
            automatic.ok().map(|binding| binding.selected.overload),
            expected.map(|op| ExactPattern::Conversion(op).identity().unwrap()),
            "{op:?}"
        );
        let mut no_target = request(&args, &target);
        no_target.expected_result_type = None;
        assert!(
            pattern.resolve(metadata, no_target, &control).is_err(),
            "{op:?}"
        );
        let pair = prepare(op, &source, &target, ReportError);
        assert_eq!(pair.bound().selected.overload, id);
    }
}

pub(super) fn reject(op: Conversion, source: &FunctionValueType, target: &FunctionValueType) {
    let catalog = catalog();
    let args = argument(source);
    let pattern = ExactPattern::Conversion(op);
    let control = CompileRecorder::new(None);
    assert!(
        pattern
            .resolve(catalog.metadata(), request(&args, target), &control)
            .is_err(),
        "{op:?}: {source:?} -> {target:?}"
    );
}

#[test]
fn opaque_erasure_is_one_way_and_cannot_confuse_nominal_carriers() {
    for (domain, carrier) in [
        (ValueLogicalType::Object, DataType::Binary),
        (ValueLogicalType::Percentile, DataType::Binary),
        (ValueLogicalType::Variant, DataType::LargeBinary),
    ] {
        let source = nominal(carrier.clone(), domain);
        let target = ty(carrier);
        prepare(OpaqueBinary, &source, &target, ReportError);
        reject(OpaqueBinary, &target, &source);
        reject(OpaqueBinary, &source, &target.with_nullable(false).unwrap());
        reject(OpaqueBinary, &source, &source);
    }
    reject(
        OpaqueBinary,
        &nominal(DataType::LargeBinary, ValueLogicalType::Json),
        &ty(DataType::LargeBinary),
    );
    reject(LargeIntText, &large_type(), &ty(DataType::Utf8View));
    reject(
        TextLargeInt,
        &ty(DataType::Utf8),
        &large_type().with_nullable(false).unwrap(),
    );
    reject(
        LargeIntSigned,
        &ty(DataType::FixedSizeBinary(16)),
        &ty(DataType::Int64),
    );
    reject(
        SignedLargeInt,
        &ty(DataType::Int64),
        &nominal(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
    );
    reject(
        LargeIntSigned,
        &large_type().with_nullable(false).unwrap(),
        &FunctionValueType::new(DataType::Int32, false),
    );
    reject(
        OperatorDecimalFloat,
        &ty(DataType::Decimal128(10, -1)),
        &ty(DataType::Float32),
    );
    reject(
        OperatorDecimalFloat,
        &ty(DataType::Decimal256(40, 2)),
        &ty(DataType::Float64),
    );
    // The common-type relation admits nullable UNKNOWN. The CAST recipe
    // cannot execute root UNKNOWN identity on behalf of a constructor.
    let catalog = catalog();
    let pattern = ExactPattern::Conversion(ArrayCommon);
    let unknown = ty(DataType::Null);
    let function = pattern.function_id().unwrap();
    let overload = pattern.identity().unwrap();
    let args = argument(&unknown);
    let mut call = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &overload,
        },
        &args,
    );
    call.request.expected_result_type = Some(&unknown);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let failure = call
        .prepare_fresh(&bound, &control)
        .expect_err("unsupported UNKNOWN identity");
    use novarocks_functions::authoring::row::{FailureClass, FailureProjection};
    assert_eq!(failure.failure_fact().class(), FailureClass::Unsupported);
    reject(
        ArrayCommon,
        &ty(DataType::Null),
        &FunctionValueType::new(DataType::Float64, false),
    );
    reject(
        TryTemporal,
        &FunctionValueType::new(DataType::Utf8, false),
        &clock(T::Timestamp(P::MICROSECONDS))
            .with_nullable(false)
            .unwrap(),
    );
}

#[test]
fn frozen_selection_rejects_temporal_integral_carriers_even_with_both_ports_rewritten() {
    let catalog = catalog();
    let metadata = catalog.metadata();
    for temporal in [
        T::Time(P::WHOLE_SECONDS),
        interval(IntervalField::Year),
        interval(IntervalField::Day),
    ] {
        let original = ty(temporal.carrier());
        let changed = clock(temporal);
        let large = large_type();
        for (op, source, target, from, to) in [
            (SignedLargeInt, &original, &large, &changed, &large),
            (LargeIntSigned, &large, &original, &large, &changed),
        ] {
            let control = CompileRecorder::new(None);
            let pattern = ExactPattern::Conversion(op);
            let valid = pattern
                .resolve(metadata, request(&argument(source), target), &control)
                .unwrap();
            let args = argument(from);
            assert!(
                metadata
                    .resolve_bound_trusted(NAME, FunctionKind::Scalar, request(&args, to), &control)
                    .is_err()
            );
            reject(op, from, to);
            let mut selected = valid.selected;
            selected.argument_types =
                FunctionArgumentTypes::from_pure_boxed(Box::new([FunctionArgumentType::Value(
                    from.clone(),
                )]));
            selected.result_type = FunctionResultType::Scalar(to.clone());
            assert!(
                metadata
                    .validate_frozen_selection(
                        &valid.function_id,
                        FunctionKind::Scalar,
                        &selected,
                        request(&args, to),
                        &control
                    )
                    .is_err()
            );
        }
    }
}

#[test]
fn frozen_selection_cannot_reselect_or_widen_a_different_target() {
    let catalog = catalog();
    let metadata = catalog.metadata();
    let control = CompileRecorder::new(None);
    let args = argument(&large_type());
    let target = ty(DataType::Int32);
    let valid = ExactPattern::Conversion(LargeIntSigned)
        .resolve(metadata, request(&args, &target), &control)
        .unwrap();
    let validate = |selected, target| {
        metadata.validate_frozen_selection(
            &valid.function_id,
            FunctionKind::Scalar,
            selected,
            request(&args, target),
            &control,
        )
    };
    validate(&valid.selected, &target).unwrap();
    let wrong_target = ty(DataType::Int64);
    assert!(validate(&valid.selected, &wrong_target).is_err());
    let mut other = valid.selected.clone();
    other.overload = ExactPattern::Conversion(SignedLargeInt).identity().unwrap();
    assert!(validate(&other, &target).is_err());
}

#[test]
fn null_lift_retains_the_whole_target_only_for_empty_active_rows() {
    let source = ty(DataType::Null);
    let nulls: ArrayRef = Arc::new(arrow_array::NullArray::new(2));
    let args = [EvaluatedArgument::Column(&nulls)];
    for target in [
        nominal(DataType::LargeBinary, ValueLogicalType::Json),
        nested::map_type(T::Timestamp(P::NANOSECONDS)),
    ] {
        for mut execution in instances(&prepare(NullLift, &source, &target, ReportError)) {
            let control = EvaluationRecorder::new(false, None);
            let result = execution
                .evaluate_checked(Selection::try_sparse(2, &[]).unwrap(), &args, &control)
                .unwrap();
            assert_eq!(result.values().data_type(), target.data_type());
            assert!(result.values().is_empty());
            assert!(result.errors().is_empty());
            assert!(matches!(
                execution.evaluate(Selection::all(2), &args, &control),
                Err(KernelFailure::InvalidProgram(_))
            ));
        }
        reject(NullLift, &source, &target.with_nullable(false).unwrap());
    }
}

#[test]
fn exact_binding_and_preparation_preserve_all_compile_refusals() {
    let catalog = catalog();
    for (op, source, target) in [
        (
            ArrayCommon,
            ty(DataType::Decimal128(20, 1)),
            ty(DataType::Float64),
        ),
        (
            TemporalWriteAssignment,
            nested::map_type(T::Timestamp(P::PICOSECONDS)),
            nested::map_type(T::Timestamp(P::MICROSECONDS)),
        ),
        (TextLargeInt, ty(DataType::Utf8View), large_type()),
        (SignedLargeInt, ty(DataType::Int32), large_type()),
        (LargeIntText, large_type(), ty(DataType::Utf8)),
    ] {
        let pattern = ExactPattern::Conversion(op);
        let args = argument(&source);
        let function = pattern.function_id().unwrap();
        let id = pattern.identity().unwrap();
        let mut call = CallCase::scalar(
            NAME,
            &catalog,
            CallBinding::Exact {
                function: &function,
                overload: &id,
            },
            &args,
        );
        call.request.expected_result_type = Some(&target);
        let report = check_compile(
            |control| call.bind(control),
            |out| out.as_ref().map(|_| ()).map_err(|e| format!("{e:?}")),
        )
        .unwrap();
        let bound = report.outcome.unwrap();
        let report = check_compile(
            |control| call.prepare_fresh(&bound, control),
            |out| out.as_ref().map(|_| ()).map_err(|e| format!("{e:?}")),
        )
        .unwrap();
        let fresh = report.outcome.unwrap();
        check_compile(
            |control| call.prepare_frozen(&bound, fresh.call_contract().effects(), control),
            |out| out.as_ref().map(|_| ()).map_err(|e| format!("{e:?}")),
        )
        .unwrap();
    }
}

#[test]
fn nested_conversion_replay_requires_the_original_purpose_ports_and_target_layout() {
    let catalog = catalog();
    let metadata = catalog.metadata();
    let control = CompileRecorder::new(None);
    let bytes = |layout| {
        ty(DataType::List(Arc::new(arrow_schema::Field::new(
            "item", layout, true,
        ))))
    };
    let view = bytes(DataType::Utf8View);
    let offset = bytes(DataType::Utf8);
    let wide = bytes(DataType::LargeUtf8);
    let original = nested::map_type(T::Timestamp(P::PICOSECONDS));
    let micros = nested::map_type(T::Timestamp(P::MICROSECONDS));
    let millis = nested::map_type(T::Timestamp(P::DEFAULT));
    for (op, source, target, other, foreign) in [
        (ArrayCommon, &view, &offset, &wide, TemporalWriteAssignment),
        (
            TemporalWriteAssignment,
            &original,
            &micros,
            &millis,
            ArrayCommon,
        ),
    ] {
        let pair = prepare(op, source, target, ReportError);
        let args = argument(source);
        let bound = pair.bound();
        let validate = |selection, target| {
            metadata.validate_frozen_selection(
                &bound.function_id,
                FunctionKind::Scalar,
                selection,
                request(&args, target),
                &control,
            )
        };
        validate(&bound.selected, target).unwrap();
        assert!(validate(&bound.selected, other).is_err());
        let mut forged = (*bound.selected).clone();
        forged.result_type = FunctionResultType::Scalar(other.clone());
        assert!(validate(&forged, target).is_err());
        let mut forged = (*bound.selected).clone();
        forged.overload = ExactPattern::Conversion(foreign).identity().unwrap();
        assert!(validate(&forged, target).is_err());
    }
    reject(ArrayCommon, &view, &bytes(DataType::Binary));
    reject(
        ArrayCommon,
        &nominal(DataType::LargeBinary, ValueLogicalType::Json),
        &ty(DataType::BinaryView),
    );
    reject(ArrayCommon, &ty(DataType::Int64), &ty(DataType::Int32));
    reject(ArrayCommon, &original, &micros);
    reject(TemporalWriteAssignment, &original, &original);
    reject(TemporalWriteAssignment, &view, &wide);
}

#[test]
fn sketch_casts_do_not_implicitly_erase_nominal_types() {
    use ExpectedRow::{SqlNull, Value};
    use arrow_array::BinaryArray;
    use novarocks_functions::value_conversion::conversion_intermediate_type;

    let binary = ty(DataType::Binary);
    let path = nominal(DataType::LargeBinary, ValueLogicalType::JsonPath);
    let input: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(b"\x02\x0c\x00\x00".as_slice()),
        Some(b"\x00".as_slice()),
        Some(b"\x02\x0c\x01\x00\x81\x29\xe1\x30".as_slice()),
        None,
        Some(b"".as_slice()),
    ]));
    for (domain, ty) in SKETCHES {
        let sketch = nominal(DataType::Binary, ty);
        assert!(
            conversion_intermediate_type(&sketch, &sketch)
                .unwrap()
                .is_none()
        );
        for (_, other) in SKETCHES {
            if other != ty {
                let wrong = nominal(DataType::Binary, other);
                assert!(conversion_intermediate_type(&sketch, &wrong).is_err());
            }
        }
        for (op, source, target) in [
            (BinaryToSketch(domain), &binary, &sketch),
            (TryBinaryToSketch(domain), &binary, &sketch),
            (SketchToBinary(domain), &sketch, &binary),
            (TrySketchToBinary(domain), &sketch, &binary),
        ] {
            if domain != SketchDomain::TDigest {
                check(
                    op,
                    source,
                    &input,
                    target,
                    &input,
                    &[Value, Value, Value, SqlNull, Value],
                );
            }
            reject(op, target, source);
            reject(op, source, &target.with_nullable(false).unwrap());
            reject(op, &path, target);
            reject(op, source, &path);
            for (_, other) in SKETCHES {
                if other != ty {
                    let wrong = nominal(DataType::Binary, other);
                    reject(op, &binary, &wrong);
                    reject(op, &wrong, &binary);
                }
            }
        }
        for (source, target) in [(&binary, &sketch), (&sketch, &binary)] {
            reject(OpaqueBinary, source, target);
            assert!(conversion_intermediate_type(source, target).is_err());
        }
    }
}

#[test]
fn jsonpath_only_converts_valid_text_and_preserves_selected_errors() {
    use ExpectedRow::{SqlNull, Value};
    use arrow_array::LargeBinaryArray;
    let source = ty(DataType::Utf8);
    let target = nominal(DataType::LargeBinary, ValueLogicalType::JsonPath);
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        Some("$"),
        Some("bad"),
        None,
        Some("$.a"),
        Some("$[0]"),
    ]));
    let expected: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(b"$".as_slice()),
        None,
        None,
        Some(b"$.a".as_slice()),
        Some(b"$[0]".as_slice()),
    ]));
    check(
        TryTextJsonPath,
        &source,
        &input,
        &target,
        &expected,
        &[Value, SqlNull, SqlNull, Value, Value],
    );
    let pair = prepare(TextJsonPath, &source, &target, ReportError);
    for mut kernel in instances(&pair) {
        let args = [EvaluatedArgument::Column(&input)];
        let control = EvaluationRecorder::new(false, None);
        let result = kernel
            .evaluate_checked(Selection::all(5), &args, &control)
            .unwrap();
        assert_eq!(result.errors().len(), 1);
        assert_eq!(result.values().to_data(), expected.to_data());
    }
}

#[test]
fn tdigest_decodes_on_cast_and_only_try_cast_nulls_malformed_input() {
    use ExpectedRow::{RowError, SqlNull, Value};
    use arrow_array::BinaryArray;
    let binary = ty(DataType::Binary);
    let sketch = nominal(DataType::Binary, ValueLogicalType::TDigest);
    let domain = SketchDomain::TDigest;
    // Trino 484 tdigest_agg(7e0), followed by one unused byte.
    let mut bytes = vec![0];
    for value in [7.0_f64, 7.0, 100.0, 1.0] {
        bytes.extend(value.to_le_bytes());
    }
    bytes.extend(1_i32.to_le_bytes());
    bytes.extend(7_f64.to_le_bytes());
    bytes.extend(1_f64.to_le_bytes());
    let valid = bytes.as_slice();
    let trailing = [valid, &[0xff]].concat();
    let input: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(valid),
        Some(&valid[..1]),
        None,
        Some(trailing.as_slice()),
        Some(valid),
    ]));
    let expected: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(valid),
        None,
        None,
        Some(valid),
        Some(valid),
    ]));
    let invalid = RowError {
        reason: DataFailureReason::Domain(kernel_reason::INVALID_TDIGEST),
        message: "Truncated TDigest header",
        public_diagnostic: None,
    };
    check(
        BinaryToSketch(domain),
        &binary,
        &input,
        &sketch,
        &expected,
        &[Value, invalid, SqlNull, Value, Value],
    );
    check(
        TryBinaryToSketch(domain),
        &binary,
        &input,
        &sketch,
        &expected,
        &[Value, SqlNull, SqlNull, Value, Value],
    );
    for op in [SketchToBinary(domain), TrySketchToBinary(domain)] {
        check(
            op,
            &sketch,
            &expected,
            &binary,
            &expected,
            &[Value, SqlNull, SqlNull, Value, Value],
        );
    }
}

#[test]
fn setdigest_extraction_checks_only_the_version_and_hll_extent() {
    use ExpectedRow::{RowError, SqlNull, Value};
    use arrow_array::BinaryArray;
    let sketch = nominal(DataType::Binary, ValueLogicalType::SetDigest);
    let hll = nominal(DataType::Binary, ValueLogicalType::HyperLogLog);
    let prefix = &[1, 8, 0, 0, 0, 2, 11, 1, 0, 0x81, 0x29, 0xe1, 0x30][..];
    let invalid_hll = &[1, 1, 0, 0, 0, 0xfe][..];
    let input: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(prefix),
        Some(&[0][..]),
        None,
        Some(invalid_hll),
        Some(prefix),
    ]));
    let expected: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&prefix[5..]),
        None,
        None,
        Some(&invalid_hll[5..]),
        Some(&prefix[5..]),
    ]));
    let bad_version = RowError {
        reason: DataFailureReason::Domain(kernel_reason::INVALID_SETDIGEST),
        message: "Legacy version of SetDigest cannot cast to HyperLogLog",
        public_diagnostic: None,
    };
    check(
        SetDigestToHll,
        &sketch,
        &input,
        &hll,
        &expected,
        &[Value, bad_version, SqlNull, Value, Value],
    );
    check(
        TrySetDigestToHll,
        &sketch,
        &input,
        &hll,
        &expected,
        &[Value, SqlNull, SqlNull, Value, Value],
    );
}
