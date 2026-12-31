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

//! Observe the private pair's binding and work, which the public row
//! contract intentionally hides from function authors.

use super::*;
use crate::{ConstantPool, SelectedValues, Selection};
use arrow_schema::Field;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

#[derive(Default)]
struct Control(AtomicUsize, Option<usize>);

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        let total = self.0.fetch_add(units as usize, Relaxed) + units as usize;
        if self.1.is_some_and(|stop| total >= stop) {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("comparison must not wait")
    }
}

impl Control {
    fn take(&self) -> usize {
        self.0.swap(0, Relaxed)
    }
}

fn wide_row(width: usize, first: &[i64], last: &[Option<i64>]) -> ArrayRef {
    let fields = (0..width)
        .map(|i| Field::new(format!("f{i}"), DataType::Int64, true))
        .collect::<Vec<_>>();
    let zeros: ArrayRef = Arc::new(Int64Array::from(vec![0; first.len()]));
    let mut columns = vec![zeros; width];
    columns[0] = Arc::new(Int64Array::from(first.to_vec()));
    columns[width - 1] = Arc::new(Int64Array::from(last.to_vec()));
    Arc::new(StructArray::new(fields.into(), columns, None))
}

#[test]
fn color_comparison_preserves_the_nominal_domain_and_null_semantics() {
    use arrow_array::Int32Array;
    use novarocks_scalar_types::ValueLogicalType;

    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let integer = FunctionValueType::new(DataType::Int32, true);
    let control = Control::default();
    let left: ArrayRef = Arc::new(Int32Array::from(vec![Some(-2), Some(-2), None]));
    let right: ArrayRef = Arc::new(Int32Array::from(vec![Some(-2), Some(0xff0000), None]));
    let arguments = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
    ];
    for (operator, nulls) in [
        (OperatorFunction::Equal, None),
        (OperatorFunction::Identical, Some(true)),
    ] {
        let predicate =
            PreparedOperatorComparison::try_new(operator, [&color, &color], &control).unwrap();
        let mut pair = predicate.bind(arguments, None, &control).unwrap();
        for (row, expected) in [Some(true), Some(false), nulls].into_iter().enumerate() {
            assert_eq!(
                pair.compare(row, row).unwrap(),
                CompositeComparisonResult::Value(expected)
            );
        }
    }
    assert!(
        PreparedOperatorComparison::try_new(OperatorFunction::Equal, [&color, &integer], &control)
            .is_err()
    );
    assert!(
        PreparedOperatorComparison::try_new(OperatorFunction::LessThan, [&color, &color], &control)
            .is_err()
    );
}

#[test]
fn wide_pair_charges_each_layout_once_then_only_demanded_fields() {
    use novarocks_scalar_types::KeyRelation;
    use novarocks_value_arrays::hash_eq::{KeyRows, PreparedKeyOperations};
    let width = 320;
    let full = wide_row(width, &[0, 1, 2, 3, 4], &[None, None, None, None, Some(4)]);
    let compact = wide_row(width, &[7, 4], &[None, Some(5)]);
    let selected = SelectedValues::try_new(
        Selection::try_sparse(5, &[1, 4]).unwrap(),
        full.data_type(),
        compact,
        Box::new([]),
    )
    .unwrap();
    let left = FunctionValueType::new(full.data_type().clone(), false);
    let right = FunctionValueType::new(selected.values().data_type().clone(), true);
    let control = Control::default();
    let predicate =
        PreparedOperatorComparison::try_new(OperatorFunction::Equal, [&left, &right], &control)
            .unwrap();
    // Independent reference for the work of two carrier checks and a single
    // domain check. The individual costs are implementation details.
    let keys = |ty| {
        PreparedKeyOperations::prepare_with_json_and_variant_leaves_observed(
            ty,
            KeyRelation::Equal,
            &mut |_| Ok::<_, KernelFailure>(()),
        )
        .unwrap()
    };
    let (lhs, rhs) = (keys(&left), keys(&right));
    let mut expected = 0;
    let mut observe = |n| {
        expected += n;
        Ok::<_, KernelFailure>(())
    };
    let l = lhs
        .bind_observed(&full, KeyRows::All, &mut observe)
        .unwrap();
    let r = rhs
        .bind_observed(selected.values(), KeyRows::All, &mut observe)
        .unwrap();
    lhs.pair_observed(l, r, &mut observe).unwrap();
    assert!(expected >= width);
    let arguments = [
        EvaluatedArgument::Column(&full),
        EvaluatedArgument::SelectedColumn(&selected),
    ];
    let stop = Control(AtomicUsize::default(), Some(expected));
    assert!(matches!(
        predicate.bind(arguments, None, &stop),
        Err(KernelFailure::Cancelled)
    ));
    assert_eq!(stop.take(), expected);
    for _ in 0..2 {
        let mut pair = predicate.bind(arguments, None, &control).unwrap();
        assert_eq!(control.take(), expected);
        assert_eq!(
            pair.compare(0, 1).unwrap(),
            CompositeComparisonResult::Value(Some(false))
        );
        // Two addresses, two root positions, two first fields.
        assert_eq!(control.take(), 6);
        assert_eq!(
            pair.compare(1, 4).unwrap(),
            CompositeComparisonResult::Value(Some(false))
        );
        assert_eq!(control.take(), 4 + 2 * width);
        assert!(
            pair.compare(1, 1).is_err(),
            "compact ordinal must match the selected batch row"
        );
    }
}

#[test]
fn pair_uses_original_constant_slot_and_checks_its_full_declaration_at_bind() {
    let control = Control::default();
    let source = wide_row(2, &[4, 4, 4], &[Some(7), Some(8), Some(9)]);
    let ty = FunctionValueType::new(source.data_type().clone(), false);
    let array = crate::test_value_ingress::array_for_binding(&source, &ty).unwrap();
    let field = Arc::new(
        ty.try_to_field("comparison")
            .unwrap()
            .with_data_type(array.data_type().clone()),
    );
    let pool = ConstantPool::try_new(
        field,
        ty.clone(),
        array.to_data(),
        novarocks_constant_types::ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let constant = pool.value(2).unwrap();
    let full = wide_row(2, &[0, 4, 2, 3, 4], &[None, None, None, None, Some(9)]);
    let predicate =
        PreparedOperatorComparison::try_new(OperatorFunction::NotEqual, [&ty, &ty], &control)
            .unwrap();
    let mut pair = predicate
        .bind(
            [
                EvaluatedArgument::Constant(&constant),
                EvaluatedArgument::Column(&full),
            ],
            None,
            &control,
        )
        .unwrap();
    assert_eq!(
        pair.compare(0, 1).unwrap(),
        CompositeComparisonResult::Value(None)
    );
    assert_eq!(
        pair.compare(1, 4).unwrap(),
        CompositeComparisonResult::Value(Some(false))
    );
    assert!(pair.compare(2, 5).is_err());
    let required = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new("f0", DataType::Int64, false),
                Field::new("f1", DataType::Int64, true),
            ]
            .into(),
        ),
        false,
    );
    let strict = PreparedOperatorComparison::try_new(
        OperatorFunction::Equal,
        [&required, &required],
        &control,
    )
    .unwrap();
    assert!(
        strict
            .bind(
                [
                    EvaluatedArgument::Constant(&constant),
                    EvaluatedArgument::Column(&full)
                ],
                None,
                &control
            )
            .is_err()
    );
}

#[test]
fn row_order_stops_at_the_first_unknown_or_deciding_member() {
    let row = |first: Vec<Option<i64>>, last: Vec<Option<i64>>| -> ArrayRef {
        Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int64, true)),
                Arc::new(Int64Array::from(first)) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Int64, true)),
                Arc::new(Int64Array::from(last)) as ArrayRef,
            ),
        ]))
    };
    let left = row(vec![None, Some(1), Some(1)], vec![Some(1), None, None]);
    let right = row(vec![None, Some(2), Some(1)], vec![Some(2), Some(1), None]);
    let ty = FunctionValueType::new(left.data_type().clone(), false);
    let arguments = [&left, &right].map(EvaluatedArgument::Column);
    let control = Control::default();
    for (operator, expected) in [
        (OperatorFunction::LessThan, [None, Some(true), None]),
        (OperatorFunction::LessThanOrEqual, [None, Some(true), None]),
        (OperatorFunction::Equal, [Some(false), Some(false), None]),
        (
            OperatorFunction::Identical,
            [Some(false), Some(false), Some(true)],
        ),
    ] {
        let predicate =
            PreparedOperatorComparison::try_new(operator, [&ty, &ty], &control).unwrap();
        let mut pair = predicate.bind(arguments, None, &control).unwrap();
        for (row, expected) in expected.into_iter().enumerate() {
            assert_eq!(
                pair.compare(row, row).unwrap(),
                CompositeComparisonResult::Value(expected)
            );
        }
    }
}
