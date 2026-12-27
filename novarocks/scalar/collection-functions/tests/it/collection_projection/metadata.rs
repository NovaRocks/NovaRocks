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
use arrow_array::{
    DictionaryArray, Int8Array, ListArray, StructArray, new_null_array, types::Int8Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Field;
use novarocks_functions::{
    FunctionArgumentType, FunctionResultType, FunctionVolatility, KernelFailure,
    PureCallPreparation, ScopedExpressionEffects,
    authoring::{FunctionInstanceState, FunctionNullBehavior},
    testkit::{CallBinding, CallCase, PreparedCallPair},
};
use novarocks_scalar_types::{DecimalOverflowPolicy, ExpressionEffects, ValueLogicalType};

// Arrow structural equality ignores dictionary ID and order. An external field
// annotation is not a grant to pass encoded children through a plain kernel.
fn external(id: i64, ordered: bool) -> ArrayRef {
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let json = json.try_to_field("json").unwrap();
    let mut metadata = json.metadata().clone();
    metadata.insert("external".to_owned(), "tag".to_owned());
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(1), None, Some(0), Some(1)]),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        )
        .unwrap(),
    );
    #[expect(
        deprecated,
        reason = "The fixture must vary the original Arrow dictionary ID independently of its values"
    )]
    let dictionary_field = Field::new_dict(
        "dictionary",
        dictionary.data_type().clone(),
        true,
        id,
        ordered,
    );
    let values = StructArray::new(
        vec![json.with_metadata(metadata), dictionary_field].into(),
        vec![new_null_array(&DataType::LargeBinary, 4), dictionary],
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let item = Field::new("external-item", values.data_type().clone(), true).with_metadata(
        std::collections::HashMap::<String, String>::from([("unknown".into(), "original".into())]),
    );
    Arc::new(ListArray::new(
        Arc::new(item),
        OffsetBuffer::new(vec![0, 2, 2, 4].into()),
        Arc::new(values),
        None,
    ))
}

#[test]
fn dictionary_identity_unknown_annotations_and_nominal_children_are_distinct_facts() {
    let source = external(17, true);
    let foreign = external(18, false);
    assert_eq!(source.data_type(), foreign.data_type());
    assert!(!novarocks_scalar_types::arrow_data_types_exact(
        source.data_type(),
        foreign.data_type()
    ));
    let authored =
        FunctionValueType::from_legacy_declared_projection(source.data_type().clone(), true);
    let DataType::List(item) = source.data_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = item.data_type() else {
        unreachable!()
    };
    let plain_item = item
        .as_ref()
        .clone()
        .with_metadata(arrow_schema::Metadata::default());
    let lost_annotation = FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(plain_item)),
        true,
    );
    assert_eq!(authored, lost_annotation);
    let mut fields = fields.to_vec();
    let mut metadata = fields[0].metadata().clone();
    metadata.remove(novarocks_scalar_types::NR_LOGICAL_TYPE_KEY);
    fields[0] = Arc::new(fields[0].as_ref().clone().with_metadata(metadata));
    let plain = item
        .as_ref()
        .clone()
        .with_data_type(DataType::Struct(fields.into()));
    let lost_domain =
        FunctionValueType::from_legacy_declared_projection(DataType::List(Arc::new(plain)), true);
    assert!(!authored.same_semantics(&lost_domain));
    let original = pool(&foreign);
    let selected = original.value(2).unwrap();
    for (target, argument) in [
        (authored.clone(), EvaluatedArgument::Column(&foreign)),
        (authored.clone(), EvaluatedArgument::Constant(&selected)),
        (lost_annotation, EvaluatedArgument::Column(&source)),
        (lost_domain, EvaluatedArgument::Column(&source)),
    ] {
        for kernel in kernels(&prepare("cardinality", &[target])) {
            assert!(matches!(
                instance(kernel).evaluate(
                    Selection::all(3),
                    &[argument],
                    &EvaluationRecorder::new(false, None)
                ),
                Err(KernelFailure::InvalidProgram(_))
            ));
        }
    }

    // Independently provide plain children in the bound layout. The enclosing
    // JSON and ROW nulls do not affect offsets and must remain untouched.
    let DataType::List(field) = authored.data_type() else {
        unreachable!()
    };
    let DataType::Struct(children) = field.data_type() else {
        unreachable!()
    };
    let entries = StructArray::new(
        children.clone(),
        vec![
            new_null_array(&DataType::LargeBinary, 4),
            Arc::new(StringArray::from(vec![
                Some("b"),
                None,
                Some("a"),
                Some("b"),
            ])),
        ],
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let plain: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(vec![0, 2, 2, 4].into()),
        Arc::new(entries),
        None,
    ));
    let before = plain.to_data();
    let result = evaluate(
        "cardinality",
        authored,
        Selection::all(3),
        EvaluatedArgument::Column(&plain),
    );
    assert_eq!(
        result.to_data(),
        arrow_array::Int64Array::from(vec![2, 0, 2]).to_data()
    );
    assert_eq!(plain.to_data(), before);
}

#[test]
fn length_binding_keeps_original_field_owners_policies_and_inherited_errors() {
    for array in [external(17, true), map(true)] {
        let source =
            FunctionValueType::from_legacy_declared_projection(array.data_type().clone(), true);
        let args = [argument(source.clone())];
        let control = CompileRecorder::new(None);
        for policy in [
            DecimalOverflowPolicy::ReportError,
            DecimalOverflowPolicy::OutputNull,
        ] {
            let mut case = CallCase::scalar(
                "cardinality",
                catalogue(),
                CallBinding::User("cardinality"),
                &args,
            );
            case.decimal_overflow_policy = policy;
            let PureCallPreparation::Scalar { arguments } = &mut case.preparation else {
                unreachable!()
            };
            *arguments = ScopedExpressionEffects::primitive(
                arguments.context(),
                ExpressionEffects {
                    may_raise_row_error: true,
                    ..ExpressionEffects::PURE_VALUE
                },
            );
            let binding = case.bind(&control).unwrap();
            let FunctionArgumentType::Value(actual) = &binding.selected.argument_types[0] else {
                unreachable!()
            };
            assert_eq!(actual, &source);
            match (source.data_type(), actual.data_type()) {
                (DataType::List(original), DataType::List(selected))
                | (DataType::Map(original, _), DataType::Map(selected, _)) => {
                    assert!(Arc::ptr_eq(original, selected))
                }
                _ => panic!("collection carrier changed"),
            }
            let mut stale = binding.selected.as_ref().clone();
            stale.result_type =
                FunctionResultType::Scalar(FunctionValueType::new(DataType::Int32, false));
            assert!(
                catalogue()
                    .metadata()
                    .validate_frozen_selection(
                        &binding.function_id,
                        binding.kind,
                        &stale,
                        case.request,
                        &control
                    )
                    .is_err()
            );
            let fresh = case.prepare_fresh(&binding, &control).unwrap();
            let effects = fresh.call_contract().effects();
            let mut altered = effects.clone();
            altered.null_behavior = FunctionNullBehavior::CalledOnNull;
            assert!(case.prepare_frozen(&binding, &altered, &control).is_err());
            let frozen = case.prepare_frozen(&binding, effects, &control).unwrap();
            let pair = PreparedCallPair::try_new(binding, fresh, frozen).unwrap();
            assert_eq!(
                pair.call_effects().value_stability,
                FunctionVolatility::Immutable
            );
            assert_eq!(
                pair.call_effects().instance_state,
                FunctionInstanceState::None
            );
            assert!(pair.call_effects().observable_effects.is_empty());
            for call in [pair.fresh(), pair.frozen()] {
                assert_eq!(call.call_contract().decimal_overflow_policy(), policy);
                assert!(
                    call.effects()
                        .for_use(case.context)
                        .unwrap()
                        .may_raise_row_error
                );
            }
        }
    }
}
