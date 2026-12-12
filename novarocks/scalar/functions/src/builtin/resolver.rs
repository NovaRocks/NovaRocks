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

//! Adapts the remaining builtin signature registry to framework selection.

use super::{catalogue, registry};
use crate::{
    binding_control::ScalarTypes,
    overload_selection::{
        self, OverloadCandidate, ResolvedScalarValueSignature, ScalarValueSignatureDecision,
    },
    scalar_construction::ResolutionFailure,
};
use novarocks_scalar_types::{PureCompileControl, ValueSchemaCreationScope};

pub type ResolveError = crate::FunctionResolutionError;
pub type ResolvedScalarFunction = crate::ResolvedFunctionSignature;

pub(super) fn resolve_scalar_value_signature_view_with_overload(
    name: &str,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
) -> Result<(usize, ResolvedScalarValueSignature), ResolveError> {
    overload_selection::value_resolution_scope(control, |work| {
        let entries = registry::scalar_signatures(name).ok_or(ResolveError::UnknownFunction)?;
        let candidates = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                Ok(OverloadCandidate {
                    index,
                    signature: &entry.signature,
                    canonical: entry.canonical(),
                    returns_null_on_unknown: catalogue::returns_null_on_unknown(
                        name,
                        entry.canonical(),
                        arguments,
                        work,
                    )?,
                    result_type: None,
                })
            })
            .collect::<Result<Vec<_>, ResolveError>>()?;
        overload_selection::select_overload_observed(&candidates, arguments, work)
    })
}

fn signature(
    name: &str,
    index: usize,
) -> Result<&'static crate::signature::Signature, ResolveError> {
    let candidates = registry::scalar_signatures(name).ok_or(ResolveError::UnknownFunction)?;
    Ok(&candidates
        .get(index)
        .ok_or_else(|| ResolveError::BadSignature("selected overload index is unknown".into()))?
        .signature)
}

pub(super) fn resolve_scalar_value_signature_view_at_overload(
    name: &str,
    index: usize,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
) -> Result<ResolvedScalarValueSignature, ResolveError> {
    overload_selection::resolve_scalar_value_signature_view_at_overload(
        || signature(name, index),
        arguments,
        control,
    )
}

pub(super) fn scalar_value_decision_at_overload(
    name: &str,
    index: usize,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
) -> Result<ScalarValueSignatureDecision<'static>, ResolveError> {
    overload_selection::scalar_value_decision_at_overload(
        || signature(name, index),
        arguments,
        control,
    )
}

pub(super) fn scalar_value_decision_at_overload_with_creator_in<H>(
    name: &str,
    index: usize,
    arguments: ScalarTypes<'_>,
    creation: &mut dyn ValueSchemaCreationScope<H>,
    control: &dyn PureCompileControl,
) -> Result<ScalarValueSignatureDecision<'static>, ResolutionFailure<H>> {
    overload_selection::scalar_value_decision_at_overload_with_creator_in(
        || signature(name, index),
        arguments,
        creation,
        control,
    )
}

// Unit tests construct their inputs as owned vectors.
#[cfg(test)]
use crate::FunctionValueType;
#[cfg(test)]
pub(crate) fn resolve_scalar_value_signature_with_overload(
    name: &str,
    arguments: &[FunctionValueType],
    control: &dyn PureCompileControl,
) -> Result<(usize, ResolvedScalarValueSignature), ResolveError> {
    resolve_scalar_value_signature_view_with_overload(
        name,
        ScalarTypes::from_values(arguments),
        control,
    )
}

#[cfg(test)]
pub(crate) fn resolve_scalar_value_signature_at_overload(
    name: &str,
    index: usize,
    arguments: &[FunctionValueType],
    control: &dyn PureCompileControl,
) -> Result<ResolvedScalarValueSignature, ResolveError> {
    resolve_scalar_value_signature_view_at_overload(
        name,
        index,
        ScalarTypes::from_values(arguments),
        control,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_scalar_types::CompilePhase;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, TimeUnit};

    fn resolve_scalar_function_signature(
        name: &str,
        types: &[DataType],
    ) -> Result<ResolvedScalarFunction, ResolveError> {
        let types: Vec<_> = types
            .iter()
            .cloned()
            .map(|ty| FunctionValueType::new(ty, true))
            .collect();
        let (_, signature) = resolve_scalar_value_signature_view_with_overload(
            name,
            ScalarTypes::from_values(&types),
            crate::binding_test_control(),
        )?;
        Ok(ResolvedScalarFunction {
            argument_types: signature
                .argument_types
                .into_iter()
                .map(|ty| ty.data_type().clone())
                .collect(),
            return_type: signature.return_type.data_type().clone(),
        })
    }

    fn resolve_scalar_function(name: &str, types: &[DataType]) -> Result<DataType, ResolveError> {
        resolve_scalar_function_signature(name, types).map(|signature| signature.return_type)
    }

    fn list_of(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    #[test]
    fn scalar_candidates_preserve_selected_targets_and_replay_exact_overloads() {
        struct Control;
        impl PureCompileControl for Control {
            fn checkpoint(
                &self,
                _: CompilePhase,
                _: u32,
            ) -> Result<(), novarocks_scalar_types::CompileControlError> {
                Ok(())
            }
        }
        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Json,
        )
        .unwrap();
        let plain = FunctionValueType::new(DataType::LargeBinary, false);
        for (name, arguments) in [
            (
                "lead",
                vec![
                    json.clone(),
                    FunctionValueType::new(DataType::Int32, false),
                    plain.clone(),
                ],
            ),
            (
                "lag",
                vec![
                    json.clone(),
                    FunctionValueType::new(DataType::Int16, true),
                    plain.clone(),
                ],
            ),
            (
                "slice",
                vec![
                    FunctionValueType::new(list_of(DataType::Int32), true),
                    FunctionValueType::new(DataType::Int32, false),
                    FunctionValueType::new(DataType::Int64, true),
                ],
            ),
            (
                "__map_element_at",
                vec![
                    FunctionValueType::new(
                        DataType::Map(
                            Arc::new(Field::new(
                                "entries",
                                DataType::Struct(
                                    vec![
                                        Field::new("key", DataType::Int64, false),
                                        Field::new("value", DataType::Utf8, true),
                                    ]
                                    .into(),
                                ),
                                false,
                            )),
                            false,
                        ),
                        true,
                    ),
                    FunctionValueType::new(DataType::Int32, true),
                ],
            ),
        ] {
            let (index, resolved) =
                resolve_scalar_value_signature_with_overload(name, &arguments, &Control).unwrap();
            assert_eq!(
                resolved.argument_types[0], arguments[0],
                "generic source stays exact: {name}"
            );
            assert_eq!(
                resolved.argument_types[1],
                FunctionValueType::new(DataType::Int64, arguments[1].nullable())
            );
            if arguments.len() == 3 {
                assert_eq!(
                    resolved.argument_types[2], arguments[2],
                    "independent D domain stays exact"
                );
            }
            assert_eq!(
                resolve_scalar_value_signature_at_overload(name, index, &arguments, &Control)
                    .unwrap(),
                resolved
            );
        }
        let narrow_map = FunctionValueType::new(
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", DataType::Utf8, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );
        assert!(
            resolve_scalar_value_signature_with_overload(
                "__map_element_at",
                &[narrow_map, FunctionValueType::new(DataType::Int64, false)],
                &Control,
            )
            .is_err(),
            "a MAP lookup may coerce only its probe to the original key type",
        );
        assert!(
            resolve_scalar_value_signature_with_overload(
                "lead",
                &[json.clone(), plain.clone()],
                &Control
            )
            .is_err(),
            "binary offset cannot widen"
        );
        assert!(
            resolve_scalar_value_signature_with_overload("lead", &[plain, json], &Control).is_err(),
            "nominal JSON cannot become a signed offset"
        );
    }

    #[test]
    fn json_producers_declare_their_value_domain_before_public_output_projection() {
        struct Control;
        impl PureCompileControl for Control {
            fn checkpoint(
                &self,
                _: CompilePhase,
                _: u32,
            ) -> Result<(), novarocks_scalar_types::CompileControlError> {
                Ok(())
            }
        }
        let text = FunctionValueType::new(DataType::Utf8, false);
        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            false,
            novarocks_scalar_types::ValueLogicalType::Json,
        )
        .unwrap();
        for (name, arguments) in [
            ("json_parse", vec![text.clone()]),
            ("__json_object_null", vec![text.clone(), json.clone()]),
            ("__json_array_absent", vec![json]),
        ] {
            let (overload, resolved) =
                resolve_scalar_value_signature_with_overload(name, &arguments, &Control).unwrap();
            assert_eq!(resolved.return_type.data_type(), &DataType::LargeBinary);
            assert_eq!(
                resolved.return_type.logical_type(),
                novarocks_scalar_types::ValueLogicalType::Json,
                "the installed function declaration owns its nominal result"
            );
            assert_eq!(
                resolve_scalar_value_signature_at_overload(name, overload, &arguments, &Control)
                    .unwrap(),
                resolved,
                "selected-overload replay preserves the same complete declaration"
            );
            let (_, coalesce) = resolve_scalar_value_signature_with_overload(
                "coalesce",
                &[
                    resolved.return_type,
                    FunctionValueType::new(DataType::Null, true),
                ],
                &Control,
            )
            .unwrap();
            assert_eq!(
                coalesce.return_type.logical_type(),
                novarocks_scalar_types::ValueLogicalType::Json
            );
        }
        let (_, upper) =
            resolve_scalar_value_signature_with_overload("upper", &[text], &Control).unwrap();
        assert_eq!(
            upper.return_type.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical,
            "a text producer retains its physical domain"
        );
    }

    #[test]
    fn resolve_unknown_function_returns_unknown_function_error() {
        let r = resolve_scalar_function("definitely_not_a_real_function", &[DataType::Int64]);
        assert_eq!(r, Err(ResolveError::UnknownFunction));
    }

    #[test]
    fn resolve_upper_returns_utf8() {
        let source = FunctionValueType::new(DataType::Utf8, false);
        let (_, resolved) = resolve_scalar_value_signature_with_overload(
            "upper",
            std::slice::from_ref(&source),
            crate::binding_test_control(),
        )
        .unwrap();
        assert_eq!(
            resolved.return_type,
            FunctionValueType::new(DataType::Utf8, true)
        );
    }

    #[test]
    fn resolve_upper_with_wrong_arity_does_not_strict_match() {
        // `upper()` has only the `(Utf8) -> Utf8` signature; passing two
        // args should give NoMatchingSignature, not Ok.
        let r = resolve_scalar_function("upper", &[DataType::Utf8, DataType::Utf8]);
        assert!(matches!(r, Err(ResolveError::NoMatchingSignature { .. })));
    }

    #[test]
    fn resolve_concat_is_variadic() {
        assert!(resolve_scalar_function("concat", &[]).is_err());
        assert!(resolve_scalar_function("concat", &[DataType::Utf8]).is_err());
        for n in 2..5 {
            let args = vec![DataType::Utf8; n];
            assert_eq!(
                resolve_scalar_function("concat", &args),
                Ok(DataType::Utf8),
                "concat with {n} args"
            );
        }
    }

    #[test]
    fn resolve_abs_picks_per_input_type_signature() {
        for (input, output) in [
            (DataType::Int8, DataType::Int8),
            (DataType::Int16, DataType::Int16),
            (DataType::Int32, DataType::Int32),
            (DataType::Int64, DataType::Int64),
            (DataType::Float32, DataType::Float32),
            (DataType::Float64, DataType::Float64),
            (DataType::Decimal128(18, 3), DataType::Decimal128(18, 3)),
        ] {
            let resolved = resolve_scalar_function_signature("abs", std::slice::from_ref(&input))
                .expect("ABS must select the exact input signature");
            assert_eq!(resolved.argument_types, [input]);
            assert_eq!(resolved.return_type, output);
        }
    }

    #[test]
    fn resolve_array_concat_propagates_element_type() {
        // `array_append(List<T>, T) -> List<T>` — polymorphic.
        let r = resolve_scalar_function("concat", &[list_of(DataType::Int64), DataType::Int64]);
        assert_eq!(r, Ok(list_of(DataType::Int64)));
    }

    #[test]
    fn resolve_coalesce_widens_through_cast_match() {
        // `coalesce(Int8, Int64)` → Int64 via Pass 3 (widening cast).
        // Strict and polymorphic-strict both fail (T can't be Int8 and
        // Int64 at once), so this exercises the widening pass.
        let r = resolve_scalar_function("coalesce", &[DataType::Int8, DataType::Int64]);
        assert_eq!(r, Ok(DataType::Int64));
    }

    #[test]
    fn resolve_if_widens_then_and_else() {
        // `if(Boolean, Int8, Int64)` → Int64.
        let r =
            resolve_scalar_function("if", &[DataType::Boolean, DataType::Int8, DataType::Int64]);
        assert_eq!(r, Ok(DataType::Int64));
    }

    #[test]
    fn resolve_ifnull_widens_arguments() {
        // `ifnull(Int8, Float64)` → Float64 (wider).
        let r = resolve_scalar_function("ifnull", &[DataType::Int8, DataType::Float64]);
        assert_eq!(r, Ok(DataType::Float64));
    }

    #[test]
    fn resolve_coalesce_with_identical_args_no_widening_needed() {
        // `coalesce(Int64, Int64, Int64)` resolves at Pass 2 (strict
        // polymorphic) without reaching Pass 3.
        let r = resolve_scalar_function(
            "coalesce",
            &[DataType::Int64, DataType::Int64, DataType::Int64],
        );
        assert_eq!(r, Ok(DataType::Int64));
    }

    #[test]
    fn resolve_now_returns_datetime_with_no_args() {
        use crate::{FunctionBindingRequest, FunctionKind, FunctionResultType};
        use novarocks_scalar_types::{TemporalPrecision, TemporalType};

        assert_eq!(
            resolve_scalar_function("now", &[]),
            Err(ResolveError::UnknownFunction)
        );
        let selected = super::super::catalogue::builtin_engine_function_catalog()
            .resolve_bound_user(
                "now",
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &[],
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
                crate::binding_test_control(),
            )
            .unwrap();
        assert_eq!(selected.function_id.as_str(), "builtin.scalar/now/v1");
        assert_eq!(
            selected.selected.overload.as_str(),
            "builtin.scalar/now/clock-v1"
        );
        assert!(selected.selected.argument_types.is_empty());
        let FunctionResultType::Scalar(result) = selected.selected.result_type else {
            panic!("now has a scalar result");
        };
        assert!(!result.nullable());
        assert_eq!(
            result.value_type().temporal(),
            Some(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::DEFAULT
            )),
        );
    }

    #[test]
    fn resolve_assert_true_2arg_returns_boolean() {
        // The 2-arg form assert_true(bool, varchar) -> bool must resolve to Boolean.
        let r = resolve_scalar_function("assert_true", &[DataType::Boolean, DataType::Utf8]);
        assert_eq!(
            r,
            Ok(DataType::Boolean),
            "assert_true(bool, varchar) must resolve to Boolean"
        );
    }

    #[test]
    fn resolve_substring_null_offset_targets_bigint() {
        let text = FunctionValueType::new(DataType::Utf8, false);
        let null = FunctionValueType::new(DataType::Null, true);
        let (_, resolved) = resolve_scalar_value_signature_with_overload(
            "substring",
            &[text.clone(), null],
            crate::binding_test_control(),
        )
        .unwrap();
        assert_eq!(
            resolved.argument_types,
            [text, FunctionValueType::new(DataType::Int64, true)]
        );
    }

    #[test]
    fn resolve_substring_reports_enforced_no_match() {
        let text = FunctionValueType::new(DataType::Utf8, false);
        for invalid_offset in [DataType::Utf8, list_of(DataType::Int32)] {
            let offset = FunctionValueType::new(invalid_offset, false);
            let error = resolve_scalar_value_signature_with_overload(
                "substring",
                &[text.clone(), offset],
                crate::binding_test_control(),
            )
            .unwrap_err();
            assert!(matches!(
                error,
                ResolveError::NoMatchingSignature { candidates: 4 }
            ));
        }
    }

    #[test]
    fn legacy_resolver_does_not_bind_date_add() {
        for arguments in [
            vec![DataType::Utf8, DataType::Float64],
            vec![
                DataType::Utf8,
                DataType::Int64,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ],
        ] {
            assert!(matches!(
                resolve_scalar_function_signature("date_add", &arguments),
                Err(ResolveError::UnknownFunction)
            ));
        }
    }

    #[test]
    fn resolve_substring_wrong_arity_reports_enforced_no_match() {
        let err = resolve_scalar_function_signature("substring", &[DataType::Utf8])
            .expect_err("an enforced function with no matching arity must not fall back");

        assert!(matches!(
            err,
            ResolveError::NoMatchingSignature { candidates: 4 }
        ));
    }
}
