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

//! These tests start with the exact argument columns produced by coercion.
//! Expression tests cover the conversions from the original input layouts.

use std::{sync::atomic::AtomicBool, time::Duration};

use arrow_array::{
    BinaryViewArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StringViewArray,
    StructArray, builder::StringViewBuilder,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::Field;
use novarocks_functions::{
    FunctionArgumentType, KernelEvaluationControl, MAX_UNOBSERVED_KERNEL_WORK,
    authoring::row::{Array as ArrayArg, Map, Nested, Row, RowInputs, RowOutput, Text},
};

use super::*;

macro_rules! writer {
    ($body:ident, $input:ty => $output:ty, |$this:pat_param, $args:pat_param, $out:ident| $block:block) => {
        impl RowFunction for $body {
            type Inputs = $input;
            type Output = $output;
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
                $args: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> {
                let $this = self;
                $block
            }
        }
    };
}

fn column<T: Array + 'static>(values: &ArrayRef) -> &T {
    values.as_any().downcast_ref().unwrap()
}

fn list(values: ArrayRef, offsets: Vec<i32>, valid: Option<Vec<bool>>) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::new(offsets.into()),
        values,
        valid.map(NullBuffer::from),
    ))
}

fn array_of(ty: TypeSpec) -> TypeSpec {
    TypeSpec::List(Box::new(ty))
}

fn strict(signature: Signature, body: impl RowFunction) -> PureEngineFunctionCatalog {
    catalogue(
        signature,
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        body,
    )
}

fn rejected() -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::InvalidValue,
        "rejected nested row",
    ))
}

struct Join;
writer!(Join, (ArrayArg<Nested>, ArrayArg<Nested>) => ArrayArg<Nested>, |_, (left, right), out| {
    for array in [left.unwrap(), right.unwrap()] {
        for item in array.iter() {
            out.element(|slot| slot.copy_from(item?))?;
        }
    }
    Ok(RowResult::Value(()))
});

fn check_join(sources: [&ArrayRef; 2], shared: bool, check: impl Fn(&ListArray)) {
    let item = array_of(TypeSpec::Any("T"));
    let catalog = strict(Signature::new(vec![item.clone(); 2], item), Join);
    let [left, right] =
        sources.map(|array| FunctionValueType::new(array.data_type().clone(), false));
    let right = if shared { left.clone() } else { right };
    assert_eq!(left.value_type().shares_storage(right.value_type()), shared);
    let arguments = [left.clone(), right.clone()].map(|value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    });
    let name = "test_row_body";
    let case = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
    let bound = case.bind(&Control).unwrap();
    assert_eq!(
        &*bound.selected.argument_types,
        &[left, right].map(FunctionArgumentType::Value)
    );
    let fresh = case.prepare_fresh(&bound, &Control).unwrap();
    let frozen = case
        .prepare_frozen(&bound, fresh.call_contract().effects(), &Control)
        .unwrap();
    for call in [fresh, frozen] {
        let PreparedPureKernel::Scalar(kernel) = call.into_prepared() else {
            panic!("scalar kernel")
        };
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, None).unwrap();
        let args = sources.map(EvaluatedArgument::Column);
        let rows = instance
            .evaluate(Selection::try_sparse(3, &[0, 2]).unwrap(), &args, &Control)
            .unwrap();
        assert!(rows.errors().is_empty());
        rows.values().to_data().validate_full().unwrap();
        assert_eq!(rows.values().data_type(), sources[0].data_type());
        check(column(rows.values()));
    }
}

#[test]
fn both_argument_trees_write_the_common_nullable_integer_layout() {
    let left = list(
        list(Arc::new(Int32Array::from(vec![1])), vec![0, 1, 1], None),
        vec![0, 1, 1, 2],
        None,
    );
    let right = list(
        list(
            Arc::new(Int32Array::from(vec![Some(2), None])),
            vec![0, 2, 2],
            Some(vec![true, false]),
        ),
        vec![0, 1, 1, 2],
        None,
    );
    for (sources, reversed) in [([&left, &right], false), ([&right, &left], true)] {
        check_join(sources, false, |output| {
            assert_eq!(output.value_offsets(), [0, 2, 4]);
            let inner = column::<ListArray>(output.values());
            let values = column::<Int32Array>(inner.values());
            let expected = if reversed {
                [Some(2), None, Some(1)]
            } else {
                [Some(1), Some(2), None]
            };
            assert_eq!(values.iter().collect::<Vec<_>>(), expected);
            assert_eq!(
                inner.value_offsets(),
                [0, if reversed { 2 } else { 1 }, 3, 3, 3]
            );
            assert_eq!([inner.is_null(2), inner.is_null(3)], [reversed, !reversed]);
        });
    }
}

#[test]
fn text_and_nested_binary_keep_the_actual_source_for_each_position() {
    let texts = ["first long text", "second long text"].map(|s| {
        list(
            Arc::new(StringViewArray::from(vec![s])),
            vec![0, 1, 1, 1],
            None,
        )
    });
    let binary = [
        b"first long binary\xff".as_slice(),
        b"second long binary\xfe".as_slice(),
    ]
    .map(|b| {
        list(
            list(Arc::new(BinaryViewArray::from(vec![b])), vec![0, 1], None),
            vec![0, 1, 1, 1],
            None,
        )
    });
    for order in [[0, 1], [1, 0]] {
        let sources = order.map(|i| &texts[i]);
        check_join(sources, false, |output| {
            assert_eq!(output.value_offsets(), [0, 2, 2]);
            let values = column::<StringViewArray>(output.values());
            for (i, source) in sources.iter().enumerate() {
                let expected =
                    column::<StringViewArray>(column::<ListArray>(source).values()).value(0);
                assert_eq!(values.value(i), expected);
                assert_eq!(values.value(i).as_ptr(), expected.as_ptr());
            }
        });
        let sources = order.map(|i| &binary[i]);
        for shared in [false, true] {
            check_join(sources, shared, |output| {
                assert_eq!(output.value_offsets(), [0, 2, 2]);
                let inner = column::<ListArray>(output.values());
                assert_eq!(inner.value_offsets(), [0, 1, 2]);
                let values = column::<BinaryViewArray>(inner.values());
                for (i, source) in sources.iter().enumerate() {
                    let source_inner = column::<ListArray>(column::<ListArray>(source).values());
                    let expected = column::<BinaryViewArray>(source_inner.values()).value(0);
                    assert_eq!(values.value(i), expected);
                    assert_eq!(values.value(i).as_ptr(), expected.as_ptr());
                }
            });
        }
    }
}

struct Rearrange;
writer!(Rearrange, Row => Row, |_, input, out| {
    let row = input.unwrap();
    let mode = row.field(0)?.read::<Integer>()?.unwrap();
    for index in [1, 0, 2, 3, 4] {
        out.field::<Nested>(|slot| slot.copy_from(row.field(index)?))?;
    }
    match mode {
        1 => Ok(RowResult::Null),
        2 => Err(rejected()),
        _ => Ok(RowResult::Value(())),
    }
});

fn record(mode: i32, width: i32) -> ArrayRef {
    let item = Arc::new(Field::new_list_field(DataType::Int32, false));
    let nums = |numbers: Vec<i32>| -> ArrayRef { Arc::new(Int32Array::from(numbers)) };
    let fixed = FixedSizeListArray::try_new_with_length(
        item.clone(),
        width,
        nums(if width == 0 {
            vec![]
        } else {
            vec![1, 2, 3, 4, 7, 8]
        }),
        None,
        3,
    )
    .unwrap();
    let large = LargeListArray::new(
        item,
        OffsetBuffer::new(vec![0i64, 1, 1, 3].into()),
        nums(vec![42, 8, 9]),
        None,
    );
    let entries = StructArray::new(
        vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]
        .into(),
        vec![nums(vec![0, 1, 3]), nums(vec![10, 11, 13])],
        None,
    );
    let map = MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(vec![0, 0, 1, 3].into()),
        entries,
        None,
        true,
    );
    Arc::new(
        StructArray::new(
            vec![
                Field::new("first", DataType::Int32, false),
                Field::new("second", DataType::Int32, false),
                Field::new("large", large.data_type().clone(), false),
                Field::new("ordered", map.data_type().clone(), false),
                Field::new("fixed", fixed.data_type().clone(), false),
            ]
            .into(),
            vec![
                nums(vec![-1, mode, 7]),
                nums(vec![-1, 21, 42]),
                Arc::new(large),
                Arc::new(map),
                Arc::new(fixed),
            ],
            Some(NullBuffer::from(vec![true, mode != 0, true])),
        )
        .slice(1, 2),
    )
}

#[test]
fn strict_null_explicit_null_and_data_mask_the_entire_fixed_subtree() {
    let catalog = strict(
        Signature::new(vec![TypeSpec::Any("R")], TypeSpec::Any("R")),
        Rearrange,
    );
    for width in [0, 2] {
        for mode in [0, 1, 2] {
            let input = record(mode, width);
            let mut instance = instantiate(
                &catalog,
                &[FunctionValueType::new(input.data_type().clone(), true)],
                None,
            );
            let args = [EvaluatedArgument::Column(&input)];
            let rows = instance
                .evaluate(Selection::all(2), &args, &Control)
                .unwrap();
            assert_eq!(rows.errors().len(), usize::from(mode == 2));
            if mode == 2 {
                assert_eq!(rows.errors()[0].selected_ordinal(), 0);
            }
            assert_eq!(rows.values().data_type(), input.data_type());
            rows.values().to_data().validate_full().unwrap();
            let result = column::<StructArray>(rows.values());
            assert!(result.is_null(0) && result.is_valid(1));
            assert_eq!(column::<Int32Array>(result.column(0)).value(1), 42);
            assert_eq!(column::<Int32Array>(result.column(1)).value(1), 7);
            let large = column::<LargeListArray>(result.column(2));
            assert_eq!(large.value_offsets(), [0, 0, 2]);
            assert_eq!(
                column::<Int32Array>(large.values()).values().as_ref(),
                &[8, 9]
            );
            let map = column::<MapArray>(result.column(3));
            assert_eq!(map.value_offsets(), [0, 0, 2]);
            assert_eq!(column::<Int32Array>(map.keys()).values().as_ref(), &[1, 3]);
            assert_eq!(
                column::<Int32Array>(map.values()).values().as_ref(),
                &[11, 13]
            );
            let fixed = column::<FixedSizeListArray>(result.column(4));
            assert_eq!(fixed.len(), 2);
            assert_eq!(fixed.values().len(), 2 * width as usize);
            if width == 2 {
                assert_eq!(&column::<Int32Array>(fixed.values()).values()[2..], &[7, 8]);
            }
        }
    }
}

struct Second;
writer!(Second, ArrayArg<Nested> => Nested, |_, input, out| {
    out.copy_from(input.unwrap().get(1)?)?;
    Ok(RowResult::Value(()))
});
struct WrapSecond;
writer!(WrapSecond, ArrayArg<Nested> => ArrayArg<Nested>, |_, input, out| {
    let value = input.unwrap().get(1)?;
    out.element(|slot| slot.copy_from(value))?;
    Ok(RowResult::Value(()))
});

#[test]
fn sliced_row_items_keep_field_order_and_distinguish_null_from_all_null_fields() {
    let fields = StructArray::new(
        vec![
            Field::new("id", DataType::Int32, true),
            Field::new("label", DataType::Utf8View, true),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![
                Some(0),
                Some(1),
                Some(2),
                Some(3),
                None,
                Some(5),
                Some(6),
            ])),
            Arc::new(StringViewArray::from(vec![
                Some("a"),
                Some("b"),
                Some("c"),
                Some("d"),
                None,
                Some("f"),
                Some("last"),
            ])),
        ],
        Some(NullBuffer::from(vec![
            true, true, false, true, true, true, true,
        ])),
    );
    let ty = fields.data_type().clone();
    let input = list(Arc::new(fields), vec![0, 1, 3, 5, 7], None).slice(1, 3);
    let item = TypeSpec::Any("E");
    let array = array_of(item.clone());
    let extract = strict(Signature::new(vec![array.clone()], item), Second);
    let wrap = strict(Signature::new(vec![array.clone()], array), WrapSecond);
    for (catalog, wrapped) in [(&extract, false), (&wrap, true)] {
        let mut instance = instantiate(
            catalog,
            &[FunctionValueType::new(input.data_type().clone(), false)],
            None,
        );
        let args = [EvaluatedArgument::Column(&input)];
        let rows = instance
            .evaluate(Selection::all(3), &args, &Control)
            .unwrap();
        assert!(rows.errors().is_empty());
        rows.values().to_data().validate_full().unwrap();
        let values = if wrapped {
            let outer = column::<ListArray>(rows.values());
            assert_eq!(outer.value_offsets(), [0, 1, 2, 3]);
            assert_eq!(outer.null_count(), 0);
            outer.values()
        } else {
            rows.values()
        };
        assert_eq!(values.data_type(), &ty);
        let rows = column::<StructArray>(values);
        assert!(rows.is_null(0) && rows.is_valid(1) && rows.is_valid(2));
        let ids = column::<Int32Array>(rows.column(0));
        let labels = column::<StringViewArray>(rows.column(1));
        assert!(ids.is_null(1) && labels.is_null(1));
        assert_eq!(ids.value(2), 6);
        assert_eq!(labels.value(2), "last");
    }
}

fn scripted(
    body: impl RowFunction,
    result: TypeSpec,
    host: &Arc<CountingAllocator>,
) -> ScalarEvaluationInstance {
    let catalog = strict(
        Signature::new(vec![TypeSpec::Int32, TypeSpec::Utf8], result),
        body,
    );
    instantiate(
        &catalog,
        &[
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Utf8View, false),
        ],
        Some(host.clone()),
    )
}

// The script starts with an optional prefix (0), abandons one row via
// NULL (1), Data (2) or a call failure (3), then writes the short row (4).
struct MapRows;
writer!(MapRows, (Integer, Text) => Map<Text, ArrayArg<Text>>, |_, (mode, value), out| {
    let mode = mode.unwrap();
    let value = value.unwrap();
    out.entry(|key, items| {
        if mode == 4 {
            key.append("b")?;
            items.element(|text| text.append("ok"))?;
        } else {
            key.append("a")?;
            let length = value.borrowed()?.len();
            for _ in 0..2 {
                items.element(|text| text.borrow(value.region(0..length)?))?;
            }
        }
        Ok(())
    })?;
    match mode {
        1 => Ok(RowResult::Null),
        2 => Err(rejected()),
        3 => Err(RowFailure::Call(KernelFailure::DeadlineExceeded)),
        _ => Ok(RowResult::Value(())),
    }
});

#[test]
fn map_row_rollback_preserves_only_prefix_sources_and_hides_draft_entries() {
    let target = TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(array_of(TypeSpec::Utf8)));
    for prefix in [false, true] {
        for mode in [1, 2, 3] {
            let mut script = vec![mode, 4];
            let mut builder = StringViewBuilder::new();
            let first = Buffer::from_vec(b"long successful prefix".to_vec());
            let abandoned = Buffer::from_vec(b"long value from discarded row".to_vec());
            if prefix {
                script.insert(0, 0);
                let index = builder.append_block(first.clone());
                builder
                    .try_append_view(index, 0, first.len() as u32)
                    .unwrap();
            }
            let index = builder.append_block(abandoned.clone());
            builder
                .try_append_view(index, 0, abandoned.len() as u32)
                .unwrap();
            builder.append_value("unused");
            let input: ArrayRef = Arc::new(builder.finish());
            drop(builder);
            let script: ArrayRef = Arc::new(Int32Array::from(script));
            let host = Arc::new(CountingAllocator::new(128 * 1024));
            let mut instance = scripted(MapRows, target.clone(), &host);
            let args = [
                EvaluatedArgument::Column(&script),
                EvaluatedArgument::Column(&input),
            ];
            let result = instance.evaluate(Selection::all(input.len()), &args, &Control);
            if mode == 3 {
                assert!(matches!(result, Err(KernelFailure::DeadlineExceeded)));
                assert_eq!(host.outstanding(), 0);
                assert!(matches!(
                    instance.evaluate(Selection::all(input.len()), &args, &Control),
                    Err(KernelFailure::InstanceFailed)
                ));
                continue;
            }
            let rows = result.unwrap();
            assert_eq!(rows.errors().len(), usize::from(mode == 2));
            if mode == 2 {
                assert_eq!(rows.errors()[0].selected_ordinal(), usize::from(prefix));
            }
            rows.values().to_data().validate_full().unwrap();
            let maps = column::<MapArray>(rows.values());
            assert_eq!(
                maps.value_offsets(),
                if prefix {
                    &[0, 1, 1, 2][..]
                } else {
                    &[0, 0, 1][..]
                }
            );
            assert!(maps.is_null(usize::from(prefix)));
            assert_eq!(maps.null_count(), 1);
            assert_eq!(maps.entries().null_count(), 0);
            let keys = column::<StringViewArray>(maps.keys());
            let items = column::<ListArray>(maps.values());
            assert_eq!(
                items.value_offsets(),
                if prefix { &[0, 2, 3][..] } else { &[0, 1][..] }
            );
            assert_eq!(keys.value(usize::from(prefix)), "b");
            let child = items.values().clone();
            if prefix {
                assert_eq!(keys.value(0), "a");
            }
            drop(rows);
            drop(input);
            assert_eq!(abandoned.strong_count(), 1);
            let texts = column::<StringViewArray>(&child);
            if prefix {
                for i in 0..2 {
                    assert_eq!(texts.value(i), "long successful prefix");
                    assert_eq!(texts.value(i).as_ptr(), first.as_ptr());
                }
            }
            assert_eq!(texts.value(texts.len() - 1), "ok");
            assert!(host.outstanding() > 0);
            drop(child);
            assert_eq!(first.strong_count(), 1);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

const BLOCK: usize = 64 * 1024;

// Each integer input selects the work to attempt in that row. Keep the
// success control and the repeated failures on exactly the same write path.
const PREFIX: i32 = 0;
const FAIL_DURING_C: i32 = 1;
const NULL_AFTER_C: i32 = 2;
const FAIL_AFTER_C: i32 = 3;
const ONLY_A: i32 = 4;
const REBORROW_B: i32 = 5;
const COMMIT_ALL: i32 = 6;

struct Blocks {
    prefix: String,
    a: String,
    c: String,
}

impl Blocks {
    fn new() -> Self {
        Self {
            prefix: "P".repeat(BLOCK),
            a: "A".repeat(BLOCK),
            c: "C".repeat(BLOCK),
        }
    }
}

writer!(Blocks, (Integer, Text) => ArrayArg<Text>, |body, (mode, value), out| {
    let mode = mode.unwrap();
    let value = value.unwrap();
    if mode == PREFIX {
        out.element(|text| text.append(&body.prefix))?;
        return Ok(RowResult::Value(()));
    }
    if mode != REBORROW_B {
        out.element(|text| text.append(&body.a))?;
    }
    if mode != ONLY_A {
        let size = value.borrowed()?.len();
        out.element(|text| text.borrow(value.region(0..size)?))?;
    }
    if mode != ONLY_A && mode != REBORROW_B {
        out.element(|text| {
            text.text(|writer| {
                writer.append(&body.c)?;
                if mode == FAIL_DURING_C {
                    return Err(rejected());
                }
                Ok(())
            })
        })?;
    }
    match mode {
        NULL_AFTER_C => Ok(RowResult::Null),
        FAIL_AFTER_C => Err(rejected()),
        _ => Ok(RowResult::Value(())),
    }
});

fn run_blocks(
    script: &[i32],
    limit: usize,
    check: impl FnOnce(&ListArray, &StringViewArray, &[usize]),
) -> Result<usize, KernelFailure> {
    let host = Arc::new(CountingAllocator::new(limit));
    let mut instance = scripted(Blocks::new(), array_of(TypeSpec::Utf8), &host);
    assert!(instance.invocation_resource_profile().is_none());
    let source: ArrayRef = Arc::new(StringViewArray::from(vec!["borrowed value for an array"]));
    let codes: ArrayRef = Arc::new(Int32Array::from(script.to_vec()));
    let args = [
        EvaluatedArgument::Column(&codes),
        EvaluatedArgument::Scalar(&source),
    ];
    let result = instance.evaluate(Selection::all(script.len()), &args, &Control);
    let rows = match result {
        Ok(rows) => rows,
        Err(error) => {
            assert_eq!(host.outstanding(), 0);
            assert!(matches!(
                instance.evaluate(Selection::all(script.len()), &args, &Control),
                Err(KernelFailure::InstanceFailed)
            ));
            return Err(error);
        }
    };
    let errors = rows
        .errors()
        .iter()
        .map(|e| e.selected_ordinal())
        .collect::<Vec<_>>();
    rows.values().to_data().validate_full().unwrap();
    let lists = column::<ListArray>(rows.values());
    let child = lists.values().clone();
    let texts = column::<StringViewArray>(&child);
    check(lists, texts, &errors);
    let original = column::<StringViewArray>(&source).value(0);
    for text in texts.iter().flatten().filter(|text| *text == original) {
        assert_eq!(text.as_ptr(), original.as_ptr());
    }
    drop(rows);
    drop(source);
    assert!(host.outstanding() > 0);
    drop(child);
    assert_eq!(host.outstanding(), 0);
    let (paid, refunded) = host.reservation_totals();
    assert_eq!(paid, refunded);
    Ok(paid)
}

#[test]
fn repeated_partial_and_complete_byte_failures_reuse_owned_capacity() {
    let paid = run_blocks(
        &[PREFIX, COMMIT_ALL],
        usize::MAX,
        |lists, values, errors| {
            assert!(errors.is_empty());
            assert_eq!(lists.value_offsets(), [0, 1, 4]);
            assert_eq!(values.value(1), "A".repeat(BLOCK));
            assert_eq!(values.value(2), "borrowed value for an array");
            assert_eq!(values.value(3), "C".repeat(BLOCK));
            assert!(
                values
                    .data_buffers()
                    .iter()
                    .any(|b| b.as_ptr() == values.value(3).as_ptr())
            );
            assert_eq!(values.data_buffers().len(), 4);
        },
    )
    .unwrap();
    let mut script = vec![PREFIX];
    for _ in 0..8 {
        script.extend([FAIL_DURING_C, NULL_AFTER_C, FAIL_AFTER_C]);
    }
    script.push(ONLY_A);
    let limit = paid + BLOCK;
    assert!(limit < (script.len() - 2) * BLOCK);
    let expected = (1..script.len() - 1)
        .filter(|&i| script[i] != NULL_AFTER_C)
        .collect::<Vec<_>>();
    run_blocks(&script, limit, |lists, values, errors| {
        assert_eq!(errors, expected);
        assert_eq!(lists.null_count(), script.len() - 2);
        assert!(
            lists.value_offsets()[1..script.len()]
                .iter()
                .all(|&v| v == 1)
        );
        assert_eq!(values.len(), 2);
        assert_eq!(values.value(0), "P".repeat(BLOCK));
        assert_eq!(values.value(1), "A".repeat(BLOCK));
        assert_eq!(values.data_buffers().len(), 2);
    })
    .unwrap();
    script.push(REBORROW_B);
    run_blocks(&script, limit, |_, values, errors| {
        assert_eq!(errors, expected);
        assert_eq!(values.len(), 3);
        assert_eq!(values.value(2), "borrowed value for an array");
        assert_eq!(values.data_buffers().len(), 3);
    })
    .unwrap();
    assert!(matches!(
        run_blocks(
            &[PREFIX, COMMIT_ALL],
            2 * BLOCK + BLOCK / 2,
            |_, _, _| panic!("rejected growth must not publish")
        ),
        Err(KernelFailure::ResourceExhausted)
    ));
}

#[derive(Default)]
struct CancelDuringWrite {
    written: AtomicUsize,
    refused: AtomicBool,
}

impl KernelEvaluationControl for CancelDuringWrite {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        assert!(!self.refused.load(Ordering::Relaxed));
        if self.written.load(Ordering::Relaxed) > 0 {
            self.refused.store(true, Ordering::Relaxed);
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("row writers never wait")
    }
}

struct Repeat(Arc<CancelDuringWrite>);
writer!(Repeat, Integer => ArrayArg<ArrayArg<Integer>>, |body, mode, out| {
    let mode = mode.unwrap();
    let count = MAX_UNOBSERVED_KERNEL_WORK as usize * 4;
    if mode == 0 {
        out.element(|list| {
            for _ in 0..count {
                list.element(|number| number.write(42))?;
                body.0.written.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })?;
    } else {
        for _ in 0..count {
            out.element(|list| if mode == 1 { list.null() } else { Ok(()) })?;
            body.0.written.fetch_add(1, Ordering::Relaxed);
        }
    }
    panic!("the writer must stop within the first row")
});

#[test]
fn long_fixed_width_null_and_empty_outputs_stop_at_the_original_refusal() {
    for mode in [0, 1, 2] {
        let progress = Arc::new(CancelDuringWrite::default());
        let host = Arc::new(CountingAllocator::new(256 * 1024));
        let catalog = strict(
            Signature::new(vec![TypeSpec::Int32], array_of(array_of(TypeSpec::Int32))),
            Repeat(progress.clone()),
        );
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(DataType::Int32, false)],
            Some(host.clone()),
        );
        let input: ArrayRef = Arc::new(Int32Array::from(vec![mode, 0]));
        let args = [EvaluatedArgument::Column(&input)];
        assert!(matches!(
            instance.evaluate(Selection::all(2), &args, progress.as_ref()),
            Err(KernelFailure::Cancelled)
        ));
        let written = progress.written.load(Ordering::Relaxed);
        assert!((1..=MAX_UNOBSERVED_KERNEL_WORK as usize).contains(&written));
        assert_eq!(host.outstanding(), 0);
        assert!(matches!(
            instance.evaluate(Selection::all(2), &args, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
        assert_eq!(progress.written.load(Ordering::Relaxed), written);
    }
}

struct DynamicField;
writer!(DynamicField, Row => Row, |_, input, out| {
    let row = input.unwrap();
    let source = row.field(0)?.read::<Integer>()?.unwrap() as usize;
    for index in [source, 1, 2] {
        out.field::<Nested>(|target| target.copy_from(row.field(index)?))?;
    }
    Ok(RowResult::Value(()))
});

#[test]
fn field_copy_rechecks_a_new_source_and_enforces_required_targets_on_reuse() {
    let catalog = strict(
        Signature::new(vec![TypeSpec::Any("R")], TypeSpec::Any("R")),
        DynamicField,
    );
    for (indices, last, valid) in [
        ([0, 1], Some(11), true),
        ([0, 2], Some(11), false),
        ([1, 1], None, false),
    ] {
        let input: ArrayRef = Arc::new(StructArray::new(
            vec![
                Field::new("required", DataType::Int32, false),
                Field::new("optional", DataType::Int32, true),
                Field::new("other", DataType::Utf8View, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(indices.to_vec())),
                Arc::new(Int32Array::from(vec![Some(10), last])),
                Arc::new(StringViewArray::from(vec!["first", "second"])),
            ],
            None,
        ));
        let host = Arc::new(CountingAllocator::new(128 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(input.data_type().clone(), false)],
            Some(host.clone()),
        );
        let args = [EvaluatedArgument::Column(&input)];
        let result = instance.evaluate(Selection::all(2), &args, &Control);
        if valid {
            let rows = result.unwrap();
            let output = column::<StructArray>(rows.values());
            assert_eq!(
                column::<Int32Array>(output.column(0)).values().as_ref(),
                &[0, 11]
            );
        } else {
            assert!(matches!(result, Err(KernelFailure::InvalidProgram(_))));
        }
        assert_eq!(host.outstanding(), 0);
    }
}

struct EmptyRow;
writer!(EmptyRow, Row => Row, |_, input, _out| {
    assert!(input.unwrap().is_empty());
    Ok(RowResult::Value(()))
});

#[test]
fn row_without_fields_still_has_one_slot_per_selected_row() {
    let catalog = strict(
        Signature::new(vec![TypeSpec::Any("R")], TypeSpec::Any("R")),
        EmptyRow,
    );
    let input: ArrayRef = Arc::new(StructArray::new_empty_fields(
        3,
        Some(NullBuffer::from(vec![false, true, true])),
    ));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(input.data_type().clone(), true)],
        None,
    );
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(Selection::try_sparse(3, &[0, 2]).unwrap(), &args, &Control)
        .unwrap();
    assert!(rows.errors().is_empty());
    let output = column::<StructArray>(rows.values());
    assert_eq!(output.len(), 2);
    assert_eq!(output.num_columns(), 0);
    assert!(output.is_null(0) && output.is_valid(1));
}

struct NullRepeat;
writer!(NullRepeat, Nested => ArrayArg<Nested>, |_, value, out| {
    out.repeat(value, 100_000)?;
    Ok(RowResult::Value(()))
});

#[test]
fn deferred_null_repeat_rejects_the_complete_list_before_expansion() {
    use novarocks_failure_types::{FailureProjection, RepresentationBoundary};
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Int64], array_of(TypeSpec::Int64)),
        FunctionNullBehavior::CalledOnNull,
        FunctionIntrinsicRowError::NoRowError,
        NullRepeat,
    );
    let value: ArrayRef = Arc::new(Int64Array::from(vec![None]));
    let args = [EvaluatedArgument::Scalar(&value)];
    for capacity in [0, 8 * 1024 * 1024] {
        let host = Arc::new(CountingAllocator::new(capacity));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(DataType::Int64, true)],
            Some(host.clone()),
        );
        let failure = instance
            .evaluate(Selection::all(21_475), &args, &Control)
            .unwrap_err();
        if capacity == 0 {
            assert!(matches!(failure, KernelFailure::ResourceExhausted));
        } else {
            let detail = failure.failure_fact().representation().unwrap();
            assert_eq!(detail.layout.code.get(), 63);
            assert_eq!(detail.boundary, RepresentationBoundary::SingleOutput);
            assert_eq!(detail.required, Some(2_147_500_000));
            assert_eq!(detail.extent_limit, Some(i32::MAX as u64));
            assert_eq!(detail.representable_prefix, None);
        }
        assert_eq!(host.outstanding(), 0);
    }
}

struct SpanRows {
    fail: bool,
    padding: bool,
}
writer!(SpanRows, (Integer, (ArrayArg<Nested>, ArrayArg<Nested>)) => ArrayArg<Nested>, |body, (mode, (left, right)), out| {
    let mode = mode.unwrap();
    let left = left.unwrap();
    let right = right.unwrap();
    if body.padding {
        out.nulls(1)?;
    } else {
        out.span(&left, 0..1)?;
    }
    if mode == 1 {
        out.span(&right, 0..1)?;
        out.repeat(right.get(0)?, 3)?;
        return if body.fail { Err(rejected()) } else { Ok(RowResult::Null) };
    }
    if mode == 2 {
        out.repeat(left.get(0)?, 2)?;
    }
    Ok(RowResult::Value(()))
});

#[test]
fn deferred_ranges_never_grow_the_previous_row_or_retain_abandoned_sources() {
    for fail in [false, true] {
        for padding in [false, true] {
            let item = array_of(TypeSpec::Utf8);
            let catalog = strict(
                Signature::new(vec![TypeSpec::Int32, item.clone(), item.clone()], item),
                SpanRows { fail, padding },
            );
            let modes: ArrayRef = Arc::new(Int32Array::from(vec![0, 1, 2]));
            let texts = [
                "prefix borrowed text",
                "abandoned text value",
                "final borrowed text",
            ];
            let left = list(
                Arc::new(StringViewArray::from(texts.to_vec())),
                vec![0, 1, 2, 3],
                None,
            );
            let right = list(
                Arc::new(StringViewArray::from(vec!["only on abandoned row"])),
                vec![0, 1],
                None,
            );
            let abandoned = Arc::downgrade(column::<ListArray>(&right).values());
            let host = Arc::new(CountingAllocator::new(512 * 1024));
            let mut instance = instantiate(
                &catalog,
                &[
                    FunctionValueType::new(DataType::Int32, false),
                    FunctionValueType::new(left.data_type().clone(), false),
                    FunctionValueType::new(right.data_type().clone(), false),
                ],
                Some(host.clone()),
            );
            let args = [
                EvaluatedArgument::Column(&modes),
                EvaluatedArgument::Column(&left),
                EvaluatedArgument::Scalar(&right),
            ];
            let empty = instance
                .evaluate(Selection::try_sparse(3, &[]).unwrap(), &args, &Control)
                .unwrap();
            assert!(empty.values().is_empty() && empty.errors().is_empty());
            drop(empty);
            let rows = instance
                .evaluate(Selection::all(3), &args, &Control)
                .unwrap();
            assert_eq!(rows.errors().len(), usize::from(fail));
            if fail {
                assert_eq!(rows.errors()[0].selected_ordinal(), 1);
                assert_eq!(rows.errors()[0].message(), "rejected nested row");
            }
            let lists = column::<ListArray>(rows.values());
            assert_eq!(lists.value_offsets(), [0, 1, 1, 4]);
            assert!(lists.is_valid(0) && lists.is_null(1) && lists.is_valid(2));
            let alias = lists.values().clone();
            let values = column::<StringViewArray>(&alias);
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                [
                    (!padding).then_some(texts[0]),
                    (!padding).then_some(texts[2]),
                    Some(texts[2]),
                    Some(texts[2])
                ]
            );
            let original = column::<StringViewArray>(column::<ListArray>(&left).values());
            assert_eq!(values.value(2).as_ptr(), original.value(2).as_ptr());
            assert_eq!(values.value(2).as_ptr(), values.value(3).as_ptr());
            drop(rows);
            drop(right);
            assert!(abandoned.upgrade().is_none());
            drop(left);
            assert!(host.outstanding() > 0);
            drop(alias);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

struct Generate;
writer!(Generate, BigInt => ArrayArg<Nested>, |_, start, out| {
    use novarocks_functions::authoring::row::SeriesValue;
    let start = start.unwrap();
    out.series(SeriesValue::BigInt(start), 3, 2, |start, step, i, _| {
        let SeriesValue::BigInt(start) = start else { panic!("BIGINT start") };
        assert_ne!(start, -1, "abandoned row reached the generator");
        Ok(SeriesValue::BigInt(start + step as i64 * i as i64))
    })?;
    if start == -1 { return Err(rejected()); }
    Ok(RowResult::Value(()))
});

#[test]
fn delayed_series_expands_only_successful_rows_after_geometry_checks() {
    let catalog = strict(
        Signature::new(vec![TypeSpec::Int64], array_of(TypeSpec::Int64)),
        Generate,
    );
    let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(-1), None, Some(4)]));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Int64, true)],
        None,
    );
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(Selection::all(4), &args, &Control)
        .unwrap();
    assert_eq!(rows.errors()[0].selected_ordinal(), 1);
    let lists = column::<ListArray>(rows.values());
    assert_eq!(lists.value_offsets(), [0, 2, 2, 2, 4]);
    assert_eq!(
        column::<Int64Array>(lists.values()).values().as_ref(),
        &[2, 5, 4, 7]
    );
}

struct MeasuredItems(Arc<AtomicUsize>);
impl RowFunction for MeasuredItems {
    type Inputs = Integer;
    type Output = ArrayArg<Integer>;
    type State = ();
    const ARRAY_PREFLIGHT: novarocks_functions::authoring::row::ArrayPreflight =
        novarocks_functions::authoring::row::ArrayPreflight::Measure;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<i32>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        match input.unwrap() {
            -1 => Err(rejected()),
            -2 => Ok(RowResult::Null),
            count => Ok(RowResult::Value(count as usize)),
        }
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<i32>,
        out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.0.fetch_add(1, Ordering::Relaxed);
        let count = input.unwrap() as usize;
        let item = out.binding().child_at(0).unwrap();
        out.check_append(count)?;
        work.with_temporary_column::<Integer, _>(
            item,
            count,
            |i, slot| slot.write(i as i32),
            |column| {
                work.with_scratch(
                    count,
                    |i| i,
                    |indices| {
                        for &i in indices.iter().rev() {
                            out.element(|slot| slot.copy_from(column.get(i)?))?;
                        }
                        Ok(())
                    },
                )
            },
        )?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn measured_arrays_check_total_before_children_and_reuse_temporary_values() {
    use novarocks_failure_types::{FailureProjection, RepresentationBoundary};
    let writes = Arc::new(AtomicUsize::new(0));
    let catalog = strict(
        Signature::new(vec![TypeSpec::Int32], array_of(TypeSpec::Int32)),
        MeasuredItems(writes.clone()),
    );
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Int32, true)],
        Some(host.clone()),
    );
    let input: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(i32::MAX),
        Some(1),
        Some(-1),
        None,
        Some(-2),
        Some(0),
        Some(3),
    ]));
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(
            Selection::try_sparse(7, &[1, 2, 3, 4, 5, 6]).unwrap(),
            &args,
            &Control,
        )
        .unwrap();
    assert_eq!(rows.errors().len(), 1);
    assert_eq!(rows.errors()[0].selected_ordinal(), 1);
    let lists = column::<ListArray>(rows.values());
    assert_eq!(lists.value_offsets(), [0, 1, 1, 1, 1, 1, 4]);
    assert!(lists.is_valid(4));
    assert_eq!(lists.null_count(), 3);
    assert_eq!(
        column::<Int32Array>(lists.values()).values().as_ref(),
        &[0, 2, 1, 0]
    );
    assert_eq!(writes.load(Ordering::Relaxed), 3);
    drop(rows);
    let failure = instance
        .evaluate(Selection::all(7), &args, &Control)
        .unwrap_err();
    let detail = failure.failure_fact().representation().unwrap();
    assert_eq!(detail.boundary, RepresentationBoundary::SingleOutput);
    assert_eq!(detail.required, Some(1 << 31));
    assert_eq!(writes.load(Ordering::Relaxed), 3);
    assert_eq!(host.outstanding(), 0);
}

struct MergePositions;
impl RowFunction for MergePositions {
    type Inputs = ArrayArg<Nested>;
    type Output = ArrayArg<Nested>;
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
        input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let array = input.unwrap();
        work.with_index(|index| {
            index.insert(3, 4)?;
            index.insert(3, 7)?;
            assert_eq!(index.find(3, |value| Ok(value == 7))?, Some(7));
            assert_eq!(index.find(3, |value| Ok(value == 1))?, None);
            assert!(matches!(
                index.find(3, |_| Err(rejected())),
                Err(RowFailure::Data(_))
            ));
            Ok(())
        })?;
        let mut positions = [0, 1, 2, 3];
        let keys = [1.0_f64, -0.0, 1.0, 0.0];
        let mut count = 0;
        work.stable_positions(&mut positions, |left, right| {
            count += 1;
            if array.len() == 2 && count == 2 {
                return Err(rejected());
            }
            Ok(keys[left].partial_cmp(&keys[right]).unwrap())
        })?;
        assert_eq!(positions, [1, 3, 0, 2]);
        for position in positions {
            out.element(|slot| slot.copy_from(array.get(position)?))?;
        }
        Ok(RowResult::Value(()))
    }
}

#[test]
fn shared_merge_keeps_ties_and_returns_the_first_comparator_failure() {
    let ty = array_of(TypeSpec::Int32);
    let catalog = strict(Signature::new(vec![ty.clone()], ty), MergePositions);
    let input = list(
        Arc::new(Int32Array::from_iter_values(0..10)),
        vec![0, 4, 6, 10],
        None,
    );
    let host = Arc::new(CountingAllocator::new(1 << 20));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(input.data_type().clone(), true)],
        Some(host.clone()),
    );
    let arguments = [EvaluatedArgument::Column(&input)];
    let output = instance
        .evaluate(Selection::all(3), &arguments, &Control)
        .unwrap();
    assert_eq!(
        output.errors(),
        &[RowDataError::with_static_reason(
            1,
            DataFailureReason::InvalidValue,
            "rejected nested row"
        )]
    );
    let lists = column::<ListArray>(output.values());
    assert_eq!(lists.value_offsets(), &[0, 4, 4, 8]);
    assert!(lists.is_null(1));
    assert_eq!(
        column::<Int32Array>(lists.values()).values().as_ref(),
        &[1, 3, 0, 2, 7, 9, 6, 8]
    );
    drop(output);
    drop(instance);
    assert_eq!(host.outstanding(), 0);
}

struct LayoutCopy;
writer!(LayoutCopy, (Nested, Integer) => Nested, |_, (source, exact), out| {
    if exact == Some(1) {
        out.copy_from(source)?;
    } else {
        out.copy_layout_from(source)?;
    }
    Ok(RowResult::Value(()))
});

#[test]
fn projecting_large_offsets_to_views_does_not_authorize_a_later_exact_copy() {
    use arrow_array::{LargeListArray, LargeStringArray};
    let strings: ArrayRef = Arc::new(LargeStringArray::from(vec![
        Some("a value beyond the inline length"),
        None,
        Some("last"),
    ]));
    let input: ArrayRef = Arc::new(LargeListArray::new(
        Arc::new(Field::new_list_field(DataType::LargeUtf8, true)),
        OffsetBuffer::new(vec![0_i64, 2, 3].into()),
        strings,
        None,
    ));
    let catalogue = strict(
        Signature::new(
            vec![TypeSpec::AnyType, TypeSpec::Int32],
            array_of(TypeSpec::Utf8),
        ),
        LayoutCopy,
    );
    for exact in [false, true] {
        let mode: ArrayRef = Arc::new(Int32Array::from(vec![0, i32::from(exact)]));
        let mut instance = instantiate(
            &catalogue,
            &[
                FunctionValueType::new(input.data_type().clone(), false),
                FunctionValueType::new(DataType::Int32, false),
            ],
            Some(Arc::new(CountingAllocator::new(128 * 1024))),
        );
        let args = [
            EvaluatedArgument::Column(&input),
            EvaluatedArgument::Column(&mode),
        ];
        let output = instance.evaluate(Selection::all(2), &args, &Control);
        if exact {
            assert!(matches!(output, Err(KernelFailure::InvalidProgram(_))));
        } else {
            let output = output.unwrap();
            assert!(output.errors().is_empty());
            let lists = column::<ListArray>(output.values());
            assert_eq!(lists.value_offsets(), &[0, 2, 3]);
            let values = column::<StringViewArray>(lists.values());
            assert_eq!(values.value(0), "a value beyond the inline length");
            assert!(values.is_null(1));
            assert_eq!(values.value(2), "last");
        }
    }
}
