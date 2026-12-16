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

//! Exercise the row adapter through ordinary registration and selection.
//! These readers return small, distinguishable values for each input shape.

use std::{sync::atomic::AtomicBool, time::Duration};

use arrow_array::{
    Array as ArrowArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, NullArray,
    StringViewArray, StructArray, types::Float64Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Field;
use novarocks_functions::{
    KernelEvaluationControl, MAX_UNOBSERVED_KERNEL_WORK,
    authoring::row::{Array, BorrowedText, Map, Nested, Row, RowInputs},
};

use super::*;

macro_rules! inspect {
    ($name:ident, $input:ty, |$args:pat_param| $body:block) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $input;
            type Output = Double;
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
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<f64>, RowFailure> $body
        }
    };
}

fn unary(
    body: impl RowFunction,
    policy: FunctionNullBehavior,
    array: &ArrayRef,
) -> ScalarEvaluationInstance {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Float64),
        policy,
        FunctionIntrinsicRowError::NoRowError,
        body,
    );
    instantiate(
        &catalog,
        &[FunctionValueType::new(array.data_type().clone(), true)],
        None,
    )
}

fn evaluate(
    body: impl RowFunction,
    policy: FunctionNullBehavior,
    array: &ArrayRef,
) -> Vec<Option<f64>> {
    let mut instance = unary(body, policy, array);
    let arguments = [EvaluatedArgument::Column(array)];
    let result = instance
        .evaluate(Selection::all(array.len()), &arguments, &Control)
        .unwrap();
    as_doubles(&result)
}

fn vectors(rows: impl IntoIterator<Item = Option<Vec<Option<f64>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows))
}

inspect!(PairArrays, (Array<Double>, Array<Double>), |pair| {
    let (left, right) = (pair.0.unwrap(), pair.1.unwrap());
    assert_eq!(left.len(), right.len());
    let mut sum = 0.;
    for (l, r) in left.iter().zip(right.iter()) {
        sum += l?.unwrap() * 100. + r?.unwrap();
    }
    Ok(RowResult::Value(sum))
});

#[test]
fn array_roots_preserve_sliced_sparse_compact_and_constant_positions() {
    let full = vectors([99., 0., 11., 2., 3., 14.].map(|v| Some(vec![Some(v)]))).slice(1, 5);
    let ty = FunctionValueType::new(full.data_type().clone(), true);
    let vector = || TypeSpec::List(Box::new(TypeSpec::Float64));
    let catalog = catalogue(
        Signature::new(vec![vector(), vector()], TypeSpec::Float64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        PairArrays,
    );
    let mut program = instantiate(&catalog, &[ty.clone(), ty.clone()], None);
    // Two leaf arrays bind inline and need no invocation scratch space.
    assert!(program.invocation_resource_profile().is_some());
    let selected = Selection::try_sparse(5, &[1, 4]).unwrap();
    let compact = SelectedValues::try_new(
        selected,
        full.data_type(),
        vectors([Some(vec![Some(5.)]), Some(vec![Some(9.)])]),
        Box::new([]),
    )
    .unwrap();
    let single = vectors([Some(vec![Some(7.)])]);
    let canonical: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Float64, true)),
        OffsetBuffer::new(vec![0, 2, 3].into()),
        Arc::new(Float64Array::from(vec![88., 99., 4.])),
        None,
    ));
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("vector").unwrap()),
        ty,
        canonical.to_data(),
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let constant = pool.value(1).unwrap();
    let view = CanonicalConstantView::from_authored_projection(&constant, &canonical);
    for (left, expected) in [
        (EvaluatedArgument::Column(&full), [Some(1105.), Some(1409.)]),
        (EvaluatedArgument::Scalar(&single), [Some(705.), Some(709.)]),
        (
            EvaluatedArgument::Constant(&constant),
            [Some(405.), Some(409.)],
        ),
        (
            EvaluatedArgument::ConstantView(view),
            [Some(405.), Some(409.)],
        ),
    ] {
        let args = [left, EvaluatedArgument::SelectedColumn(&compact)];
        assert_eq!(
            as_doubles(&program.evaluate(selected, &args, &Control).unwrap()),
            expected
        );
    }
    let empty = Selection::try_sparse(5, &[]).unwrap();
    let args = [
        EvaluatedArgument::Column(&full),
        EvaluatedArgument::Scalar(&single),
    ];
    assert!(as_doubles(&program.evaluate(empty, &args, &Control).unwrap()).is_empty());
}

inspect!(Classify, Array<Nested>, |array| {
    let Some(array) = array else {
        return Ok(RowResult::Value(-1.));
    };
    if array.is_empty() {
        return Ok(RowResult::Value(0.));
    }
    let item = array.get(0)?;
    assert!(item.binding().value_type().nullable());
    assert_eq!(item.binding().data_type(), &DataType::Null);
    assert!(item.is_null());
    Ok(RowResult::Value(1.))
});

#[test]
fn strict_and_nullable_roots_distinguish_null_empty_and_unknown_item() {
    let lists: ArrayRef = Arc::new(
        LargeListArray::new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::new(vec![0i64, 1, 1, 1, 2].into()),
            Arc::new(NullArray::new(2)),
            Some(NullBuffer::from(vec![true, false, true, true])),
        )
        .slice(1, 3),
    );
    use FunctionNullBehavior::{CalledOnNull, Strict};
    assert_eq!(
        evaluate(Classify, Strict, &lists),
        [None, Some(0.), Some(1.)]
    );
    assert_eq!(
        evaluate(Classify, CalledOnNull, &lists),
        [Some(-1.), Some(0.), Some(1.)]
    );
}

inspect!(FixedField, Row, |row| {
    let Some(row) = row else {
        return Ok(RowResult::Value(-1.));
    };
    assert_eq!(row.len(), 2);
    let array = row.field(1)?;
    assert!(!array.binding().value_type().nullable());
    assert!(matches!(
        array.binding().data_type(),
        DataType::FixedSizeList(..)
    ));
    let items = array.read::<Array<Integer>>()?.unwrap();
    assert_eq!(row.field(0)?.read::<Integer>()?, Some(42));
    if items.is_empty() {
        return Ok(RowResult::Value(0.));
    }
    assert_eq!(items.len(), 2);
    assert_eq!(items.get(0)?, Some(7));
    assert_eq!(items.get(1)?, Some(8));
    Ok(RowResult::Value(78.))
});

#[test]
fn required_fixed_field_uses_the_current_slice_and_preserves_zero_width_rows() {
    for (width, values, expected) in [(2, vec![1, 2, 3, 4, 7, 8], 78.), (0, vec![], 0.)] {
        let child = FixedSizeListArray::try_new_with_length(
            Arc::new(Field::new("item", DataType::Int32, false)),
            width,
            Arc::new(Int32Array::from(values)),
            None,
            3,
        )
        .unwrap();
        let rows: ArrayRef = Arc::new(
            StructArray::new(
                vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("coords", child.data_type().clone(), false),
                ]
                .into(),
                vec![Arc::new(Int32Array::from(vec![0, 1, 42])), Arc::new(child)],
                Some(NullBuffer::from(vec![true, false, true])),
            )
            .slice(1, 2),
        );
        assert_eq!(
            evaluate(FixedField, FunctionNullBehavior::CalledOnNull, &rows),
            [Some(-1.), Some(expected)]
        );
    }
}

inspect!(RowItems, Array<Row<(Integer, Decimal128)>>, |array| {
    let mut result = 0.;
    for item in array.unwrap().iter() {
        let Some(row) = item? else {
            result += 1.;
            continue;
        };
        let (id, amount) = row.fields()?;
        result += match (id, amount) {
            (None, None) => 2.,
            (Some(3), Some(4)) => 4.,
            _ => panic!("unexpected ordered fields"),
        };
    }
    Ok(RowResult::Value(result))
});

#[test]
fn typed_row_items_skip_hidden_and_unselected_out_of_precision_decimals() {
    let decimals = Decimal128Array::from(vec![Some(100), Some(100), None, Some(4)])
        .with_precision_and_scale(2, 0)
        .unwrap();
    let rows = StructArray::new(
        vec![
            Field::new("id", DataType::Int32, true),
            Field::new("amount", DataType::Decimal128(2, 0), true),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![Some(0), Some(1), None, Some(3)])),
            Arc::new(decimals),
        ],
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let lists: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", rows.data_type().clone(), true)),
        OffsetBuffer::new(vec![0, 1, 4].into()),
        Arc::new(rows),
        None,
    ));
    let mut program = unary(RowItems, FunctionNullBehavior::Strict, &lists);
    let args = [EvaluatedArgument::Column(&lists)];
    let selected = Selection::try_sparse(2, &[1]).unwrap();
    assert_eq!(
        as_doubles(&program.evaluate(selected, &args, &Control).unwrap()),
        [Some(7.)]
    );
    assert!(matches!(
        program.evaluate(Selection::all(2), &args, &Control),
        Err(KernelFailure::Internal(_))
    ));
}

inspect!(MapEntries, Map<BorrowedText, Array<BorrowedText>>, |map| {
    let map = map.unwrap();
    if map.is_empty() { return Ok(RowResult::Value(0.)); }
    let mut entries = map.iter();
    let (key,values) = entries.next().unwrap()?;
    assert_eq!(key,Some("a"));
    let values = values.unwrap();
    assert_eq!(values.len(),2);
    assert_eq!(values.get(0)?,Some("long nested value"));
    assert_eq!(values.get(1)?,None);
    let (key,values) = entries.next().unwrap()?;
    assert_eq!(key,Some("b"));
    assert!(values.is_none());
    assert!(entries.next().is_none());
    Ok(RowResult::Value(2.))
});

#[test]
fn map_reads_corresponding_keys_and_optional_array_values_after_slicing() {
    let values = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8View, true)),
        OffsetBuffer::new(vec![0, 1, 3, 3].into()),
        Arc::new(StringViewArray::from(vec![
            Some("hidden"),
            Some("long nested value"),
            None,
        ])),
        Some(NullBuffer::from(vec![true, true, false])),
    );
    let entries = StructArray::new(
        vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("value", values.data_type().clone(), true),
        ]
        .into(),
        vec![
            Arc::new(StringViewArray::from(vec!["hidden", "a", "b"])),
            Arc::new(values),
        ],
        None,
    );
    let maps: ArrayRef = Arc::new(
        MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 1, 3, 3].into()),
            entries,
            None,
            true,
        )
        .slice(1, 2),
    );
    assert_eq!(
        evaluate(MapEntries, FunctionNullBehavior::Strict, &maps),
        [Some(2.), Some(0.)]
    );
}

#[derive(Default)]
struct Progress {
    visited: AtomicUsize,
    refused: AtomicBool,
}

impl KernelEvaluationControl for Progress {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        assert!(!self.refused.load(Ordering::Relaxed));
        if self.visited.load(Ordering::Relaxed) > 0 {
            self.refused.store(true, Ordering::Relaxed);
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("a nested row reader never waits");
    }
}

struct Scan(Arc<Progress>);

impl RowFunction for Scan {
    type Inputs = Array<Double>;
    type Output = Double;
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
        array: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        for item in array.unwrap().iter() {
            item?;
            self.0.visited.fetch_add(1, Ordering::Relaxed);
        }
        panic!("cancellation must stop this row before the scan completes")
    }
}

#[test]
fn fixed_width_items_observe_cancellation_within_one_row_and_latch_it() {
    let progress = Arc::new(Progress::default());
    let bound = MAX_UNOBSERVED_KERNEL_WORK as usize;
    let lists = vectors([Some(vec![Some(1.); 4 * bound])]);
    let mut instance = unary(
        Scan(Arc::clone(&progress)),
        FunctionNullBehavior::Strict,
        &lists,
    );
    let args = [EvaluatedArgument::Column(&lists)];
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, progress.as_ref()),
        Err(KernelFailure::Cancelled)
    ));
    let visited = progress.visited.load(Ordering::Relaxed);
    assert!((1..=bound).contains(&visited));
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &Control),
        Err(KernelFailure::InstanceFailed)
    ));
    assert_eq!(progress.visited.load(Ordering::Relaxed), visited);
}

inspect!(SumFields, Row<(Integer, Integer)>, |row| {
    let (left, right) = row.unwrap().fields()?;
    Ok(RowResult::Value(f64::from(left.unwrap() + right.unwrap())))
});

#[test]
fn branching_input_storage_and_fixed_output_follow_the_call_host() {
    let column: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("first", DataType::Int32, false),
            Field::new("second", DataType::Int32, false),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![3])),
            Arc::new(Int32Array::from(vec![4])),
        ],
        None,
    ));
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Float64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        SumFields,
    );
    let types = [FunctionValueType::new(column.data_type().clone(), false)];
    let args = [EvaluatedArgument::Column(&column)];
    let host = Arc::new(CountingAllocator::new(16 * 1024));
    let mut instance = instantiate(&catalog, &types, Some(host.clone()));
    assert!(instance.invocation_resource_profile().is_none());
    let result = instance
        .evaluate(Selection::all(1), &args, &Control)
        .unwrap();
    assert_eq!(as_doubles(&result), [Some(7.)]);
    assert!(host.reservation_totals().1 > 0);
    let output = Arc::clone(result.values());
    drop(result);
    assert!(host.outstanding() > 0);
    drop(output);
    assert_eq!(host.outstanding(), 0);

    let refused = Arc::new(CountingAllocator::new(0));
    let mut instance = instantiate(&catalog, &types, Some(refused.clone()));
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &Control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(refused.outstanding(), 0);
}

inspect!(NominalItem, Array<Nested>, |array| {
    use novarocks_functions::authoring::row::{BorrowedBytes, LargeInt, Variant};
    use novarocks_scalar_types::ValueLogicalType;

    let item = array.unwrap().get(0)?;
    assert!(item.is_null());
    match item.binding().value_type().domain().unwrap() {
        ValueLogicalType::LargeInt => {
            assert!(item.read::<Uuid>().is_err());
            assert_eq!(item.read::<LargeInt>()?, None);
            Ok(RowResult::Value(1.))
        }
        ValueLogicalType::Variant => {
            assert!(item.read::<BorrowedBytes>().is_err());
            assert_eq!(item.read::<Variant>()?, None);
            Ok(RowResult::Value(2.))
        }
        _ => panic!("unexpected nominal domain"),
    }
});

#[test]
fn null_generic_items_retain_the_original_nominal_domain() {
    use novarocks_scalar_types::{
        ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
    };

    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Float64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        NominalItem,
    );
    for (domain, carrier, expected) in [
        (
            ValueLogicalType::LargeInt,
            DataType::FixedSizeBinary(16),
            1.,
        ),
        (ValueLogicalType::Variant, DataType::LargeBinary, 2.),
    ] {
        let column: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", carrier.clone(), true)),
            OffsetBuffer::new(vec![0, 1].into()),
            arrow_array::new_null_array(&carrier, 1),
            None,
        ));
        let storage = ValueTypeStorageLifetime::pure();
        let item =
            ValueTypeRef::try_new(ValueKind::Nominal(domain), true, storage.clone()).unwrap();
        let ty = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(ValueKind::List(item), false, storage.clone()).unwrap(),
            ValueLayout::try_new(column.data_type(), storage).unwrap(),
        )
        .unwrap();
        let mut instance = instantiate(&catalog, &[ty], None);
        let args = [EvaluatedArgument::Column(&column)];
        let result = instance
            .evaluate(Selection::all(1), &args, &Control)
            .unwrap();
        assert_eq!(as_doubles(&result), [Some(expected)]);
    }
}

#[test]
fn fixed_output_distinguishes_broadcast_before_allocation() {
    use novarocks_failure_types::{FailureProjection, RepresentationBoundary};
    let input = vectors([Some(vec![Some(1.)])]);
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Float64),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        ArrayLength,
    );
    let types = [FunctionValueType::new(input.data_type().clone(), true)];
    let arguments = [EvaluatedArgument::Scalar(&input)];
    let rows = isize::MAX as usize / size_of::<f64>() + 1;
    let mut instance = instantiate(&catalog, &types, None);
    let failure = instance
        .evaluate(Selection::all(rows), &arguments, &Control)
        .err()
        .unwrap();
    assert_eq!(
        failure.failure_fact().representation().unwrap().boundary,
        RepresentationBoundary::SingleOutput
    );
}
inspect!(ArrayLength, Array<Double>, |array| {
    Ok(RowResult::Value(array.unwrap().len() as f64))
});
