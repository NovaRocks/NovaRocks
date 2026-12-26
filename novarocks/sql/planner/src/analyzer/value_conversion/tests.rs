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

//! Inspect the exact conversion bound to the typed expression.

use super::*;
use arrow::array::{Array, Int64Array};
use arrow::datatypes::DataType;
use novarocks_functions::{ConstantPool, ConstantValue};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueLogicalType,
};
use std::sync::{Arc, Mutex};

struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        if let Some((at, _)) = self.stop {
            assert!(trace.len() < at, "no callback after original refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((at, error)) if trace.len() == at => Err(error),
            _ => Ok(()),
        }
    }
}
fn control(stop: Option<(usize, CompileControlError)>) -> Control {
    Control {
        trace: Default::default(),
        stop,
    }
}
fn source() -> TypedExpr {
    let value_type = FunctionValueType::new(DataType::Int64, false);
    let pool = ConstantPool::try_new(
        Arc::new(value_type.try_to_field("source").unwrap()),
        value_type.clone(),
        Int64Array::from(vec![-99, 42]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::FunctionSpecialization,
        &control(None),
    )
    .unwrap();
    TypedExpr {
        kind: ExprKind::Constant(pool.value(1).unwrap()),
        value_type,
    }
}
#[test]
fn hyperloglog_and_qdigest_require_explicit_binary_casts() {
    use ValueLogicalType as Type;
    use novarocks_functions::authoring::ExactPattern;
    use novarocks_functions::value_conversion::SketchDomain as Sketch;
    use novarocks_scalar_types::TrinoCastMode::{Explicit, Implicit, StoreAssignment, Try};

    let control = control(None);
    let finalizer = BindingFinalizer::ordinary(
        sql_catalog![Conversion],
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        &control,
    );
    let cast = |source, target, mode| {
        cast_with_trino_mode(
            source,
            target,
            mode,
            novarocks_sql_parser::SYNTHETIC,
            &finalizer,
            crate::constant::test_constant_policy(),
        )
    };
    let binary = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Binary(vec![0xff])),
        value_type: FunctionValueType::new(DataType::Binary, false),
    };
    let domains = [
        (Sketch::HyperLogLog, Type::HyperLogLog),
        (Sketch::QDigestBigint, Type::QDigestBigint),
        (Sketch::QDigestReal, Type::QDigestReal),
        (Sketch::QDigestDouble, Type::QDigestDouble),
        (Sketch::TDigest, Type::TDigest),
        (Sketch::SetDigest, Type::SetDigest),
    ];
    let nominal =
        |domain| FunctionValueType::try_with_logical_type(DataType::Binary, true, domain).unwrap();
    for (domain, ty) in domains {
        let sketch = nominal(ty);
        for (mode, from_bytes, to_bytes) in [
            (
                Explicit,
                Conversion::BinaryToSketch(domain),
                Conversion::SketchToBinary(domain),
            ),
            (
                Try,
                Conversion::TryBinaryToSketch(domain),
                Conversion::TrySketchToBinary(domain),
            ),
        ] {
            let converted = cast(binary.clone(), sketch.clone(), mode).unwrap();
            let restored = cast(converted.clone(), binary.value_type.clone(), mode).unwrap();
            for (expr, op, target) in [
                (&converted, from_bytes, &sketch),
                (&restored, to_bytes, &binary.value_type),
            ] {
                let ExprKind::FunctionCall { binding, .. } = &expr.kind else {
                    panic!("expected selected byte conversion");
                };
                assert_eq!(
                    binding.result_constraint_origin(),
                    &Origin::ExplicitValueConversion
                );
                assert_eq!(
                    binding.resolved().selected.overload,
                    ExactPattern::Conversion(op).identity().unwrap()
                );
                assert_eq!(expr.value_type, target.with_nullable(mode == Try).unwrap());
            }
            let identity = cast(converted.clone(), sketch.clone(), mode).unwrap();
            assert_eq!(identity.value_type, converted.value_type);
            for (_, other) in domains {
                if ty == Type::SetDigest && other == Type::HyperLogLog {
                    let extracted = cast(converted.clone(), nominal(other), mode).unwrap();
                    let ExprKind::FunctionCall { binding, .. } = &extracted.kind else {
                        panic!("expected selected extraction");
                    };
                    let op = if mode == Try {
                        Conversion::TrySetDigestToHll
                    } else {
                        Conversion::SetDigestToHll
                    };
                    assert_eq!(
                        binding.resolved().selected.overload,
                        ExactPattern::Conversion(op).identity().unwrap()
                    );
                    for purpose in [Implicit, StoreAssignment] {
                        assert!(cast(converted.clone(), nominal(other), purpose).is_err());
                    }
                } else if other != ty {
                    assert!(cast(converted.clone(), nominal(other), mode).is_err());
                }
            }
            for other in [Implicit, StoreAssignment] {
                assert!(cast(binary.clone(), sketch.clone(), other).is_err());
                assert!(cast(converted.clone(), binary.value_type.clone(), other).is_err());
            }
        }
    }
}

#[test]
fn materialized_conversion_binding_retains_original_pool_and_selected_ordinal() {
    let source = source();
    let ExprKind::Constant(original) = &source.kind else {
        panic!("checked source");
    };
    let target = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let output = convert_value_domain_with_catalog(
        sql_catalog![Conversion],
        source.clone(),
        target.clone(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &control(None),
    )
    .unwrap();
    assert_eq!(output.value_type, target);
    let ExprKind::FunctionCall { args, .. } = output.kind else {
        panic!("actual selected conversion");
    };
    let ExprKind::Constant(retained) = &args[0].kind else {
        panic!("checked source must remain checked");
    };
    assert_eq!(retained.try_i64().unwrap(), Some(42));
    assert_eq!(retained.ordinal(), 1);
    assert!(Arc::ptr_eq(
        original.pool().array(),
        retained.pool().array()
    ));
    assert!(Arc::ptr_eq(
        original.pool().field_ref(),
        retained.pool().field_ref()
    ));
    let baseline = control(None);
    convert_value_domain_with_catalog(
        sql_catalog![Conversion],
        source.clone(),
        target.clone(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &baseline,
    )
    .unwrap();
    let trace = baseline.trace.into_inner().unwrap();
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 1..=trace.len() {
            let original_control = control(Some((at, error.clone())));
            let failure = convert_value_domain_with_catalog(
                sql_catalog![Conversion],
                source.clone(),
                target.clone(),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                crate::constant::test_constant_policy(),
                &original_control,
            )
            .unwrap_err();
            assert_eq!(failure.control_error(), Some(error.clone()));
            assert_eq!(*original_control.trace.lock().unwrap(), trace[..at]);
        }
    }
}
#[test]
fn materialized_typed_null_conversion_never_reconstructs_syntax_literal() {
    let source_type = FunctionValueType::new(DataType::Int64, true);
    let value = ConstantValue::null(
        Arc::new(source_type.try_to_field("source").unwrap()),
        source_type.clone(),
        crate::constant::test_constant_policy(),
        CompilePhase::FunctionSpecialization,
        &control(None),
    )
    .unwrap();
    let target = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let output = convert_value_domain_with_catalog(
        sql_catalog![Identity],
        TypedExpr {
            kind: ExprKind::Constant(value),
            value_type: source_type,
        },
        target,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &control(None),
    )
    .unwrap();
    assert!(output.value_type.nullable());
    assert_eq!(output.value_type.logical_type(), ValueLogicalType::Json);
    let ExprKind::Constant(value) = output.kind else {
        panic!("materialized NULL retains the checked owner");
    };
    assert_eq!(value.value_type(), &output.value_type);
    assert_eq!(value.try_binary().unwrap(), None);
    assert!(value.pool().field_ref().metadata().as_arc().is_none());
    assert!(value.pool().source_metadata_namespace().is_none());
}
