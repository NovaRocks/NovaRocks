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
use novarocks_functions::testkit::{BoundCall, CompileRecorder};
use novarocks_scalar_types::{FunctionArgumentTypes, ValueLogicalType};

fn clock(ty: TemporalType) -> FunctionValueType {
    typed_value(ValueKind::Temporal(ty), ty.carrier())
}

fn unknown() -> FunctionValueType {
    FunctionValueType::new(DataType::Null, true)
}

fn text(name: &'static str) -> TypeSpec {
    TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument(name))
}

fn varchar(width: u32, layout: DataType) -> FunctionValueType {
    typed_value(
        ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, width).unwrap()),
        layout,
    )
}

fn catalogue(signature: &Signature) -> PureEngineFunctionCatalog {
    installed(&bound([(
        "ordinary",
        part(vec![batch_overload(signature.clone())]),
    )]))
}

// Check the original SQL request, then replay the selected formals as the
// inputs the expression layer would supply after applying coercions.
fn replay(
    catalog: &PureEngineFunctionCatalog,
    signature: &Signature,
    inputs: &[FunctionValueType],
    formals: &[FunctionValueType],
    expected: Option<&FunctionValueType>,
    output: &FunctionValueType,
) -> BoundCall {
    let control = CompileRecorder::new(None);
    let args: Vec<_> = inputs.iter().cloned().map(argument).collect();
    let mut case = CallCase::scalar(NAME, catalog, CallBinding::User(NAME), &args);
    case.request.expected_result_type = expected;
    let bound = case.bind(&control).unwrap();
    assert_eq!(bound.selected.overload, identity(signature));
    assert_eq!(bound.selected.argument_types.len(), formals.len());
    for (index, ty) in formals.iter().enumerate() {
        assert_eq!(formal(&bound, index), ty);
    }
    assert_eq!(result(&bound), output);
    let converted: Vec<_> = formals.iter().cloned().map(argument).collect();
    let mut selected = CallCase::scalar(
        NAME,
        catalog,
        CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        },
        &converted,
    );
    selected.request.expected_result_type = Some(output);
    catalog
        .metadata()
        .validate_frozen_selection(
            &bound.function_id,
            FunctionKind::Scalar,
            &bound.selected,
            selected.request,
            &control,
        )
        .unwrap();
    let pair = certify_pair(&selected, &bound.selected.overload);
    assert_eq!(pair.bound().selected, bound.selected);
    bound
}

#[test]
fn date_diff_binds_shared_precision_in_argument_order() {
    use TemporalPrecision as P;
    use TemporalType as T;
    for (spec, family) in [
        (TypeSpec::Time("p"), T::Time as fn(P) -> T),
        (TypeSpec::TimeWithTimeZone("p"), T::TimeWithTimeZone),
        (TypeSpec::Timestamp("p"), T::Timestamp),
        (
            TypeSpec::TimestampWithTimeZone("p"),
            T::TimestampWithTimeZone,
        ),
    ] {
        let signature = Signature::new(vec![text("x"), spec.clone(), spec], TypeSpec::Int64);
        let catalog = catalogue(&signature);
        let unit = varchar(4, DataType::Utf8);
        let zero = clock(family(P::WHOLE_SECONDS));
        let millis = clock(family(P::DEFAULT));
        let long = clock(family(P::PICOSECONDS));
        let null = unknown();
        let known = zero.with_nullable(false).unwrap();
        for (left, right, target) in [
            (&known, &null, &zero),
            (&null, &known, &millis),
            (&zero, &known, &zero),
            (&millis, &long, &long),
            (&long, &null, &long),
        ] {
            replay(
                &catalog,
                &signature,
                &[unit.clone(), left.clone(), right.clone()],
                &[
                    unit.clone(),
                    target.with_nullable(left.nullable()).unwrap(),
                    target.with_nullable(right.nullable()).unwrap(),
                ],
                None,
                &FunctionValueType::new(DataType::Int64, true),
            );
        }
    }
}

#[test]
fn date_conversion_and_fixed_temporal_targets_keep_the_sql_domain() {
    use TemporalPrecision as P;
    use TemporalType as T;
    use novarocks_scalar_types::{
        IntervalField::{Day, Hour, Second},
        IntervalQualifier,
    };
    let signature = fixed(
        TypeSpec::Timestamp("p"),
        TypeSpec::TimestampWithTimeZone("p"),
    );
    let catalog = catalogue(&signature);
    for (input, p) in [
        (unknown(), P::DEFAULT),
        (
            FunctionValueType::new(DataType::Date32, true),
            P::WHOLE_SECONDS,
        ),
        (clock(T::Timestamp(P::WHOLE_SECONDS)), P::WHOLE_SECONDS),
    ] {
        replay(
            &catalog,
            &signature,
            &[input],
            &[clock(T::Timestamp(p))],
            None,
            &clock(T::TimestampWithTimeZone(p)),
        );
    }
    let micros = FunctionValueType::new(
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        true,
    );
    assert!(matches!(
        bind_types(&catalog, &[micros]),
        Err(FunctionBindingError::NoMatchingOverload)
    ));

    let hour = T::Interval(IntervalQualifier::new(Hour, Hour, 1, P::WHOLE_SECONDS).unwrap());
    let range = T::Interval(IntervalQualifier::new(Day, Second, 2, P::MICROSECONDS).unwrap());
    let zoned = T::TimestampWithTimeZone(P::DEFAULT);
    let fixed = fixed(
        TypeSpec::FixedTemporal(range),
        TypeSpec::FixedTemporal(zoned),
    );
    let catalog = catalogue(&fixed);
    replay(
        &catalog,
        &fixed,
        &[clock(hour)],
        &[clock(range)],
        None,
        &clock(zoned),
    );
    assert!(
        catalog
            .public_function_overloads()
            .any(|row| row.argument_types == "interval day(2) to second(6)"
                && row.return_type == "timestamp(3) with time zone")
    );
}

#[test]
fn date_parse_keeps_independent_widths_and_layouts_at_each_port() {
    let result = TemporalType::Timestamp(TemporalPrecision::DEFAULT);
    let signature = Signature::new(vec![text("x"), text("y")], TypeSpec::FixedTemporal(result));
    let catalog = catalogue(&signature);
    for (a, b) in [
        (DataType::Utf8, DataType::Utf8View),
        (DataType::Utf8View, DataType::Utf8),
    ] {
        let format = varchar(2, b.clone());
        for (source, formal) in [
            (unknown(), varchar(0, DataType::Utf8View)),
            (varchar(1, a.clone()), varchar(1, a.clone())),
            (varchar(4, a.clone()), varchar(4, a.clone())),
            (
                typed_value(
                    ValueKind::BoundedCharacter(
                        CharacterType::new(CharacterKind::Char, 4).unwrap(),
                    ),
                    a.clone(),
                ),
                varchar(4, DataType::Utf8View),
            ),
        ] {
            replay(
                &catalog,
                &signature,
                &[source, format.clone()],
                &[formal, format.clone()],
                None,
                &clock(result),
            );
        }
        let args = [varchar(4, a.clone()), format.clone()];
        let selected = bind_types(&catalog, &args).unwrap();
        let swapped = [argument(varchar(4, b)), argument(varchar(2, a))];
        let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &swapped);
        assert!(
            catalog
                .metadata()
                .validate_frozen_selection(
                    &selected.function_id,
                    FunctionKind::Scalar,
                    &selected.selected,
                    case.request,
                    &Control
                )
                .is_err()
        );
    }
}

#[test]
fn ordinary_bytes_default_to_views_and_only_explicit_boundaries_accept_offsets() {
    let timestamp = clock(TemporalType::Timestamp(TemporalPrecision::DEFAULT));
    let json = nominal(ValueLogicalType::Json);
    for (signature, inputs, formals, view, offsets, large) in [
        (
            Signature::new(vec![TypeSpec::Timestamp("p"), text("x")], TypeSpec::Utf8),
            vec![timestamp.clone(), varchar(2, DataType::Utf8)],
            vec![timestamp.clone(), varchar(2, DataType::Utf8)],
            DataType::Utf8View,
            DataType::Utf8,
            DataType::LargeUtf8,
        ),
        (
            Signature::new(vec![TypeSpec::Timestamp("p"), text("x")], TypeSpec::Utf8),
            vec![timestamp.clone(), varchar(2, DataType::Utf8View)],
            vec![timestamp.clone(), varchar(2, DataType::Utf8View)],
            DataType::Utf8View,
            DataType::Utf8,
            DataType::LargeUtf8,
        ),
        (
            Signature::new(vec![TypeSpec::Timestamp("p"), text("x")], TypeSpec::Utf8),
            vec![timestamp.clone(), unknown()],
            vec![timestamp, varchar(0, DataType::Utf8View)],
            DataType::Utf8View,
            DataType::Utf8,
            DataType::LargeUtf8,
        ),
        (
            fixed(TypeSpec::Json, TypeSpec::Utf8),
            vec![json.clone()],
            vec![json.clone()],
            DataType::Utf8View,
            DataType::Utf8,
            DataType::LargeUtf8,
        ),
        (
            fixed(TypeSpec::Json, TypeSpec::Binary),
            vec![json.clone()],
            vec![json.clone()],
            DataType::BinaryView,
            DataType::Binary,
            DataType::LargeBinary,
        ),
    ] {
        let signature = signature.with_explicit_result_layout();
        let catalog = catalogue(&signature);
        let view = FunctionValueType::new(view, true);
        let offsets = FunctionValueType::new(offsets, true);
        let default = replay(&catalog, &signature, &inputs, &formals, None, &view);
        let explicit = replay(
            &catalog,
            &signature,
            &inputs,
            &formals,
            Some(&offsets),
            &offsets,
        );
        let args: Vec<_> = formals.into_iter().map(argument).collect();
        let mut call = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
        assert!(
            catalog
                .metadata()
                .validate_frozen_selection(
                    &explicit.function_id,
                    FunctionKind::Scalar,
                    &explicit.selected,
                    call.request,
                    &Control
                )
                .is_err()
        );
        call.request.expected_result_type = Some(&offsets);
        assert!(
            catalog
                .metadata()
                .validate_frozen_selection(
                    &default.function_id,
                    FunctionKind::Scalar,
                    &default.selected,
                    call.request,
                    &Control
                )
                .is_err()
        );
        for wrong in [
            FunctionValueType::new(large, true),
            offsets.with_nullable(false).unwrap(),
            json.clone(),
        ] {
            let mut call = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args);
            call.request.expected_result_type = Some(&wrong);
            assert!(call.bind(&Control).is_err());
        }
    }
}

fn nominal(domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, domain).unwrap()
}

#[test]
fn json_scalar_selects_original_domains_including_unknown_and_standard_decimal() {
    use TypeSpec::*;
    let signatures = [
        Unknown,
        Boolean,
        Int8,
        Int16,
        Int32,
        Int64,
        Float32,
        Float64,
        SqlDecimal,
        Number,
        text("x"),
        Character(CharacterKind::Char, CharacterWidth::Argument("x")),
        Date,
        Time("p"),
        TimeWithTimeZone("p"),
        Timestamp("p"),
        TimestampWithTimeZone("p"),
    ]
    .map(|ty| fixed(ty, Json).with_exact_inputs());
    let catalog = installed(&bound([(
        "scalar",
        part(signatures.iter().cloned().map(batch_overload).collect()),
    )]));
    let rows: Vec<_> = catalog.public_function_overloads().collect();
    assert_eq!(rows.len(), 17);
    for name in ["unknown", "number", "decimal(p,s)", "varchar(x)", "char(x)"] {
        assert_eq!(
            rows.iter()
                .filter(|row| row.argument_types == name && row.return_type == "json")
                .count(),
            1
        );
    }
    let json = nominal(ValueLogicalType::Json);
    let decimal = FunctionValueType::new(DataType::Decimal128(38, 37), true);
    for (index, ty) in [
        (0, unknown()),
        (8, decimal.clone()),
        (9, nominal(ValueLogicalType::Number)),
        (10, varchar(3, DataType::Utf8)),
        (
            11,
            typed_value(
                ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 3).unwrap()),
                DataType::Utf8View,
            ),
        ),
        (12, FunctionValueType::new(DataType::Date32, true)),
        (
            15,
            clock(TemporalType::Timestamp(TemporalPrecision::WHOLE_SECONDS)),
        ),
    ] {
        let args = [ty];
        replay(&catalog, &signatures[index], &args, &args, None, &json);
    }
    let negative = FunctionValueType::new(DataType::Decimal128(3, -1), true);
    for bad in [
        negative.clone(),
        json,
        FunctionValueType::new(DataType::LargeBinary, true),
        FunctionValueType::new(DataType::LargeUtf8, true),
    ] {
        assert!(matches!(
            bind_types(&catalog, &[bad]),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
    let valid = bind_types(&catalog, &[decimal]).unwrap();
    let args = [argument(negative.clone())];
    let call = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &valid.function_id,
            overload: &valid.selected.overload,
        },
        &args,
    );
    assert!(matches!(
        call.bind(&Control),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
    let mut invalid = (*valid.selected).clone();
    invalid.argument_types =
        FunctionArgumentTypes::from_pure_boxed(Box::new([FunctionArgumentType::Value(
            negative.clone(),
        )]));
    assert!(
        catalog
            .metadata()
            .validate_frozen_selection(
                &valid.function_id,
                FunctionKind::Scalar,
                &invalid,
                call.request,
                &Control
            )
            .is_err()
    );
    // Coefficient-only numeric authors retain their original Arrow domain.
    let coefficient = fixed(Decimal128Of("D"), Decimal128Of("D"));
    bind_types(&catalogue(&coefficient), &[negative]).unwrap();
}

#[test]
fn json_text_preserves_untyped_null_and_original_text() {
    let signature = fixed(TypeSpec::JsonText, TypeSpec::Json);
    let catalog = catalogue(&signature);
    assert!(
        catalog
            .public_function_overloads()
            .any(|row| row.argument_types == "varchar(x)" && row.return_type == "json")
    );
    for input in [
        unknown(),
        varchar(4, DataType::Utf8),
        varchar(7, DataType::Utf8View),
    ] {
        let args = [input];
        replay(
            &catalog,
            &signature,
            &args,
            &args,
            None,
            &nominal(ValueLogicalType::Json),
        );
    }
    assert!(matches!(
        bind_types(&catalog, &[FunctionValueType::new(DataType::Int64, true)]),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

#[test]
fn json_constructors_check_group_domains_and_arity_before_the_result_hook() {
    let key = varchar(3, DataType::Utf8);
    let other = varchar(8, DataType::Utf8View);
    let value = nominal(ValueLogicalType::Json);
    let binary = FunctionValueType::new(DataType::LargeBinary, true);
    for (signature, good, bad) in [
        (
            Signature::json_array(),
            vec![vec![value.clone()], vec![value.clone(); 3]],
            vec![vec![binary.clone()], vec![key.clone()], vec![unknown()]],
        ),
        (
            Signature::json_pairs(),
            vec![
                vec![key.clone(), value.clone()],
                vec![key.clone(), other, value.clone(), value.clone()],
            ],
            vec![
                vec![key.clone()],
                vec![key.clone(), value.clone(), value.clone()],
                vec![value.clone(), key.clone()],
                vec![key.clone(), binary],
                vec![key.clone(), value.clone(), key.clone(), value.clone()],
            ],
        ),
    ] {
        let mut overload = batch_overload(signature.clone());
        overload.effects.null_behavior = FunctionNullBehavior::CalledOnNull;
        overload.result_type = Some(|_, _, work| {
            work.step()?;
            Ok(ScalarResultType::Declared { nullable: false })
        });
        let catalog = installed(&bound([("construct", part(vec![overload]))]));
        for args in std::iter::once(Vec::new()).chain(good) {
            replay(
                &catalog,
                &signature,
                &args,
                &args,
                None,
                &value.with_nullable(false).unwrap(),
            );
        }
        for args in bad {
            assert!(matches!(
                bind_types(&catalog, &args),
                Err(FunctionBindingError::NoMatchingOverload)
            ));
        }
    }
}

#[test]
fn coercion_visits_applicable_zone_candidates_in_author_order_before_unknown_ties() {
    let stamp = TypeSpec::TimestampWithTimeZone("p");
    let zone = Signature::new(vec![stamp.clone(), text("x")], stamp.clone());
    let offset = Signature::new(
        vec![
            stamp.clone(),
            TypeSpec::Interval(IntervalPattern::DayToSecond, "q"),
        ],
        stamp,
    );
    let actual = clock(TemporalType::TimestampWithTimeZone(
        TemporalPrecision::WHOLE_SECONDS,
    ));
    let inputs = [actual.clone(), unknown()];
    let mut first = batch_overload(zone.clone());
    first.result_type = Some(|args, _, _| {
        assert_eq!(args[1], varchar(0, DataType::Utf8View));
        Err(FunctionBindingError::InvalidBinding("zone hook".into()))
    });
    let mut second = batch_overload(offset.clone());
    second.result_type =
        Some(|_, _, _| Err(FunctionBindingError::InvalidBinding("offset hook".into())));
    let metadata = bound([("first", part(vec![first])), ("second", part(vec![second]))]);
    let ordered = metadata.definitions()[0]
        .binding_declaration()
        .unwrap()
        .overloads();
    assert_eq!(ordered[0].identity, identity(&offset));
    assert_eq!(ordered[1].identity, identity(&zone));
    assert_eq!(
        bind_types(&installed(&metadata), &inputs).unwrap_err(),
        FunctionBindingError::InvalidBinding("zone hook".into())
    );
    let catalog = installed(&bound([(
        "both",
        part(vec![batch_overload(zone.clone()), batch_overload(offset)]),
    )]));
    replay(
        &catalog,
        &zone,
        &inputs,
        &[actual.clone(), varchar(0, DataType::Utf8View)],
        None,
        &actual,
    );
}

#[test]
fn unlisted_specialization_remains_a_public_candidate_and_replays() {
    let mut special = fixed(TypeSpec::Int64, TypeSpec::Int64);
    let id = identity(&special);
    special.omit_public_signature();
    assert_eq!(identity(&special), id);
    let public = fixed(TypeSpec::Float64, TypeSpec::Int64);
    let catalog = installed(&bound([(
        "ordinary",
        part(vec![
            batch_overload(special),
            batch_overload(public.clone()),
        ]),
    )]));
    let rows = catalog.public_function_overloads().collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    assert_eq!(*rows[0].overload_id, identity(&public));
    let args = [argument(FunctionValueType::new(DataType::Int64, false))];
    certify_pair(
        &CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &args),
        &id,
    );
}
