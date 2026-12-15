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
use arrow_array::{BooleanArray, Date32Array, StructArray};
use arrow_schema::Field;
use novarocks_functions::authoring::row::{Nested, Row, RowInputs, RowOutput};

struct MixedFields;

impl RowFunction for MixedFields {
    type Inputs = Row;
    type Output = Row;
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
        output: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let row = input.unwrap();
        for index in 0..row.len() {
            output.field::<Nested>(|target| target.copy_from(row.field(index)?))?;
        }
        if matches!(row.field(0)?.read::<Integer>()?, Some(7 | 8)) {
            return Err(RowFailure::Data(RowDataError::with_static_reason(
                0,
                DataFailureReason::InvalidValue,
                "reject after mixed fields",
            )));
        }
        Ok(RowResult::Value(()))
    }
}

#[test]
fn adjacent_failures_across_a_bitmap_boundary_preserve_mixed_fields() {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Any("R")], TypeSpec::Any("R")),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        MixedFields,
    );
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter_values(0..12)),
        Arc::new(BooleanArray::from_iter(
            (0..12).map(|i| (i != 10).then_some(i % 3 == 0)),
        )),
        Arc::new(
            Decimal128Array::from_iter_values(-12..0)
                .with_precision_and_scale(11, 4)
                .unwrap(),
        ),
        Arc::new(Date32Array::from_iter_values(-6..6)),
    ];
    let fields = columns
        .iter()
        .enumerate()
        .map(|(i, col)| Field::new(format!("f{i}"), col.data_type().clone(), i == 1))
        .collect::<Vec<_>>();
    let input: ArrayRef = Arc::new(StructArray::new(fields.into(), columns.clone(), None));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(input.data_type().clone(), true)],
        None,
    );
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(Selection::all(12), &args, &Control)
        .unwrap();
    assert_eq!(
        rows.errors()
            .iter()
            .map(RowDataError::selected_ordinal)
            .collect::<Vec<_>>(),
        [7, 8]
    );
    let result = rows
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    result.to_data().validate_full().unwrap();
    assert_eq!(result.data_type(), input.data_type());
    for i in 0..12 {
        assert_eq!(result.is_null(i), matches!(i, 7 | 8));
        if result.is_valid(i) {
            for (expected, actual) in columns.iter().zip(result.columns()) {
                assert_eq!(expected.slice(i, 1).to_data(), actual.slice(i, 1).to_data());
            }
        }
    }
}
