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

//! Public call path for the lazily iterated byte readers.
use super::*;
use arrow_array::{BinaryArray, BinaryViewArray, LargeStringArray, StringArray, StringViewArray};
use novarocks_functions::{
    authoring::row::{Bytes, Text, TextValue, VariadicBytes, VariadicText},
    testkit::{ControlEvent, ControlTrace, EvaluationRecorder, Injection, callback_causes},
};

fn widths(output: &SelectedValues<'_>) -> Vec<Option<i64>> {
    assert!(output.errors().is_empty());
    output
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect()
}

fn units(trace: &ControlTrace<KernelFailure>) -> u64 {
    assert!(trace.violation.is_none());
    trace
        .events
        .iter()
        .map(|event| match event {
            ControlEvent::Checkpoint { units } => u64::from(*units),
            other => panic!("unexpected evaluation event: {other:?}"),
        })
        .sum()
}

struct TextSuffix;

impl RowFunction for TextSuffix {
    type Inputs = (Text, Variadic<Text>);
    type Output = BigInt;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (prefix, values): (
            Option<TextValue<'batch, 'row, 'control>>,
            VariadicText<'row, 'control>,
        ),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let prefix = prefix.expect("NULL prefix must skip this body");
        let mut width = prefix.byte_len() as i64;
        assert_eq!(values.len(), values.iter().len());
        for value in values.iter() {
            let digit = match value? {
                Some(value) => {
                    assert_eq!(value.as_str()?.len(), value.byte_len());
                    value.byte_len() as i64
                }
                None => 9,
            };
            width = width * 10 + digit;
        }
        Ok(RowResult::Value(width))
    }
}

fn prefix_catalogue() -> PureEngineFunctionCatalog {
    catalogue(
        Signature::variadic(vec![TypeSpec::AnyType; 3], TypeSpec::Int64),
        FunctionNullBehavior::StrictPositions(Box::new([0])),
        FunctionIntrinsicRowError::NoRowError,
        TextSuffix,
    )
}

#[test]
fn prefix_and_tail_keep_their_own_sparse_compact_scalar_and_pool_coordinates() {
    let catalogue = prefix_catalogue();
    let types = [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Utf8,
        DataType::Utf8,
    ]
    .map(|ty| FunctionValueType::new(ty, true));
    let pool = ConstantPool::try_new(
        Arc::new(types[4].try_to_field("constant").unwrap()),
        types[4].clone(),
        StringArray::from(vec!["other", "中"]).to_data(),
        ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 1,
            max_logical_elements: 2,
            max_retained_buffer_bytes: 4096,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 0,
            max_metadata_bytes: 256,
            max_library_validation_work: 65536,
            max_library_validation_bytes: 8192,
        },
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let constant = pool.value(1).unwrap();
    let prefix: ArrayRef = Arc::new(StringArray::from(vec![
        Some("unused"),
        Some("/"),
        None,
        Some("é"),
    ]));
    let column: ArrayRef = Arc::new(LargeStringArray::from(vec![
        Some("before"),
        Some("unused"),
        None,
        Some("unused"),
        Some("abcd"),
    ]));
    let column = column.slice(1, 4);
    let selection = Selection::try_sparse(4, &[1, 2, 3]).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        &DataType::Utf8View,
        Arc::new(StringViewArray::from(vec!["x", "unused", ""])),
        Box::new([]),
    )
    .unwrap();
    let scalar: ArrayRef = Arc::new(StringArray::from(vec!["ab"]));
    let args = [
        EvaluatedArgument::Column(&prefix),
        EvaluatedArgument::Column(&column),
        EvaluatedArgument::SelectedColumn(&compact),
        EvaluatedArgument::Scalar(&scalar),
        EvaluatedArgument::Constant(&constant),
    ];
    let mut instance = instantiate(&catalogue, &types, None);
    let result = instance.evaluate(selection, &args, &Control).unwrap();
    assert_eq!(widths(&result), [Some(19123), None, Some(24023)]);
    let empty = Selection::try_sparse(4, &[]).unwrap();
    let mut all = args;
    let empty_compact = SelectedValues::try_new(
        empty,
        &DataType::Utf8View,
        Arc::new(StringViewArray::from(Vec::<&str>::new())),
        Box::new([]),
    )
    .unwrap();
    all[2] = EvaluatedArgument::SelectedColumn(&empty_compact);
    assert!(widths(&instance.evaluate(empty, &all, &Control).unwrap()).is_empty());
    use novarocks_failure_types::FailureProjection;
    let error = instance.evaluate(empty, &args, &Control).unwrap_err();
    assert!(matches!(error, KernelFailure::Source(_)));
    assert_eq!(
        error.failure_fact(),
        novarocks_functions::EvaluationContractError::ArgumentSelection.failure_fact()
    );
}

#[test]
fn null_prefix_cannot_hide_a_required_null_tail_and_wrong_domains_do_not_prepare() {
    let catalogue = prefix_catalogue();
    let types = [
        FunctionValueType::new(DataType::Utf8, true),
        FunctionValueType::new(DataType::Utf8, false),
    ];
    let mut instance = instantiate(&catalogue, &types, None);
    let nulls: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
    let args = [EvaluatedArgument::Scalar(&nulls); 2];
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &Control),
        Err(KernelFailure::InvalidProgram(_))
    ));
    let arguments = [DataType::Utf8, DataType::Binary].map(|ty| FunctionArgument::Value {
        value_type: FunctionValueType::new(ty, true),
        constant: None,
    });
    let name = "test_row_body";
    for count in [1, 2] {
        let call = CallCase::scalar(
            name,
            &catalogue,
            CallBinding::User(name),
            &arguments[..count],
        );
        if let Ok(bound) = call.bind(&Control) {
            assert!(call.prepare_fresh(&bound, &Control).is_err());
        }
    }
}

struct TextPasses(usize);
impl RowFunction for TextPasses {
    type Inputs = Variadic<Text>;
    type Output = BigInt;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: VariadicText<'row, 'control>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let pass = || -> Result<i64, KernelFailure> {
            let mut count = 0;
            for value in values.iter().take(self.0) {
                if value?.is_some() {
                    count += 1;
                }
            }
            Ok(count)
        };
        let first = pass()?;
        assert_eq!(pass()?, first);
        Ok(RowResult::Value(first))
    }
}

#[test]
fn only_demanded_suffix_items_advance_work_and_each_pass_can_stop() {
    let empty: ArrayRef = Arc::new(StringArray::from(vec![""]));
    let null: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
    let args = (0..320)
        .map(|i| EvaluatedArgument::Scalar(if i % 2 == 0 { &empty } else { &null }))
        .collect::<Vec<_>>();
    let types = vec![FunctionValueType::new(DataType::Utf8, true); args.len()];
    let make = |take, count| {
        prepare(
            &catalogue(
                Signature::variadic(vec![TypeSpec::Utf8; 3], TypeSpec::Int64),
                FunctionNullBehavior::CalledOnNull,
                FunctionIntrinsicRowError::NoRowError,
                TextPasses(take),
            ),
            &types[..count],
        )
    };
    // Broadcast shape and required validation happen once per batch. A
    // second row must not scan the ignored tail before the body starts.
    let extra_row = |count| {
        let mut instance = ScalarEvaluationInstance::instantiate(make(1, count)).unwrap();
        let mut cost = |rows| {
            let control = EvaluationRecorder::new(false, None);
            let result = instance
                .evaluate(Selection::all(rows), &args[..count], &control)
                .unwrap();
            assert_eq!(widths(&result), vec![Some(1); rows]);
            units(&control.snapshot())
        };
        cost(2) - cost(1)
    };
    assert_eq!(extra_row(2), extra_row(320));
    let short = make(1, args.len());
    let all = make(320, args.len());
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let run = |kernel, injection| {
        let control = EvaluationRecorder::new(false, injection);
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        let result = instance.evaluate(Selection::all(1), &args, &control);
        if result.is_err() {
            assert!(matches!(
                instance.evaluate(Selection::all(1), &args, &control),
                Err(KernelFailure::InstanceFailed)
            ));
        }
        (result, control.snapshot())
    };
    let (one, partial) = run(short, None);
    assert_eq!(widths(&one.unwrap()), [Some(1)]);
    let (result, trace) = run(all.clone(), None);
    assert_eq!(widths(&result.unwrap()), [Some(160)]);
    // Both calls bind the same columns. The two longer walks each touch
    // exactly 319 more nullable values, without walking any payload.
    assert_eq!(units(&trace) - units(&partial), 2 * 319);
    for cause in callback_causes(["variadic text"; 3]) {
        for position in trace.injectable_positions() {
            let (result, stopped) = run(
                all.clone(),
                Some(Injection {
                    position,
                    cause: cause.clone(),
                }),
            );
            assert!(matches!(result, Err(error) if error == cause));
            assert!(stopped.violation.is_none());
            assert!(stopped.matches_prefix(trace.prefix_at(position).unwrap()));
            assert_eq!(host.outstanding(), 0);
        }
    }
}

struct BinaryWidths;
impl RowFunction for BinaryWidths {
    type Inputs = Variadic<Bytes>;
    type Output = BigInt;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: VariadicBytes<'row, 'control>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let mut total = 0;
        for value in values.iter() {
            if let Some(value) = value? {
                total += value.byte_len() as i64;
            }
        }
        Ok(RowResult::Value(total))
    }
}

#[test]
fn binary_lengths_have_constant_work_across_offset_and_view_payload_sizes() {
    let catalogue = catalogue(
        Signature::variadic(vec![TypeSpec::Binary; 3], TypeSpec::Int64),
        FunctionNullBehavior::CalledOnNull,
        FunctionIntrinsicRowError::NoRowError,
        BinaryWidths,
    );
    let types = [DataType::Binary, DataType::BinaryView].map(|ty| FunctionValueType::new(ty, true));
    let mut instance = instantiate(&catalogue, &types, None);
    let mut run = |len| {
        let bytes = vec![0xff; len];
        let left: ArrayRef = Arc::new(BinaryArray::from(vec![Some(bytes.as_slice()), None]));
        let right: ArrayRef = Arc::new(BinaryViewArray::from(vec![bytes.as_slice(), b""]));
        let args = [
            EvaluatedArgument::Column(&left),
            EvaluatedArgument::Column(&right),
        ];
        let control = EvaluationRecorder::new(false, None);
        let result = instance
            .evaluate(Selection::all(2), &args, &control)
            .unwrap();
        assert_eq!(widths(&result), [Some(2 * len as i64), Some(0)]);
        units(&control.snapshot())
    };
    assert_eq!(run(1), run(64 * 1024));
}
