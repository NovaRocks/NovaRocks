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

//! Check scalar preimages against actual rows and the comparison semantics
//! of the declared type, independently of the provider's cut arithmetic.

use std::cmp::Ordering;
use std::ops::Bound::{Excluded, Included, Unbounded};

use arrow_array::{ArrayRef, Date32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use novarocks_value_arrays::decode::PreparedTemporalArray;

use super::{
    BoundCall, CompileRecorder,
    scalar::{ExpectedRow, ScalarCase, check_scalar},
};
use crate::preimage::{BoundPreimage, Constant, Exactness, Range, Ranges, Value};
use crate::{FunctionArgumentType, FunctionValueType, PureEngineFunctionCatalog};

pub fn bind(
    catalog: &PureEngineFunctionCatalog,
    call: &BoundCall,
    unit: Option<&str>,
) -> Option<BoundPreimage> {
    let control = CompileRecorder::new(None);
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let declaration = catalog
        .installed_overload_observed(
            &call.function_id,
            call.kind,
            &call.selected.overload,
            &control,
        )
        .unwrap();
    let constants = unit.map(Constant::Varchar);
    let bound = declaration
        .bind_preimage(
            &call.selected,
            usize::from(unit.is_some()),
            constants.as_slice(),
            &mut work,
        )
        .unwrap();
    work.finish().unwrap();
    bound
}

pub fn project(
    bound: &BoundPreimage,
    result: &FunctionValueType,
    ranges: Vec<Range>,
) -> Option<Ranges> {
    let control = CompileRecorder::new(None);
    let mut work =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let result = Ranges::new(result.clone(), ranges, &mut work).unwrap();
    let projection = bound.project(&result, &mut work).unwrap();
    work.finish().unwrap();
    projection.map(|projection| {
        assert_eq!(projection.exactness, Exactness::Exact);
        projection.ranges
    })
}

fn read(ty: &FunctionValueType, values: &ArrayRef, row: usize) -> Value {
    if let Some(temporal) = ty.value_type().temporal() {
        let reader = PreparedTemporalArray::bind(temporal, values.as_ref(), ty.nullable()).unwrap();
        return Value::Temporal(reader.value(row).unwrap().unwrap());
    }
    match ty.data_type() {
        DataType::Date32 => Value::Date(
            values
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Int64 => Value::BigInt(
            values
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        ),
        other => panic!("unexpected preimage type {other:?}"),
    }
}

fn compare(ty: &FunctionValueType, a: Value, b: Value) -> Ordering {
    match (a, b) {
        (Value::Date(a), Value::Date(b)) => a.cmp(&b),
        (Value::BigInt(a), Value::BigInt(b)) => a.cmp(&b),
        (Value::Temporal(a), Value::Temporal(b)) => {
            let ty = ty.value_type().temporal().unwrap();
            a.relation_key(ty)
                .unwrap()
                .cmp(&b.relation_key(ty).unwrap())
        }
        other => panic!("mismatched comparison values {other:?}"),
    }
}

fn contains(input: &Ranges, value: Value) -> bool {
    let cmp = |cut| compare(input.value_type(), value, cut);
    input.ranges().iter().any(|r| {
        let low = match r.low {
            Unbounded => true,
            Included(v) => cmp(v).is_ge(),
            Excluded(v) => cmp(v).is_gt(),
        };
        low && match r.high {
            Unbounded => true,
            Included(v) => cmp(v).is_le(),
            Excluded(v) => cmp(v).is_lt(),
        }
    })
}

/// Full column inputs with any unit preceding the argument being inverted.
/// Error rows are checked by the scalar suite and must disable totality.
pub fn check_comparisons(
    case: &ScalarCase<'_>,
    unit: Option<&str>,
    total: bool,
    cuts: &[Value],
) -> BoundPreimage {
    let report = check_scalar(case).unwrap();
    let call = report.pair.bound();
    let bound = bind(case.call.catalogue, call, unit).unwrap();
    assert_eq!(bound.total(), total);
    let ordinal = usize::from(unit.is_some());
    let FunctionArgumentType::Value(input) = &call.selected.argument_types[ordinal] else {
        panic!("expected scalar input")
    };
    let samples = &report.runs[0];
    assert_eq!(samples.values.len(), case.batch_rows);
    assert!(!total || samples.errors.is_empty());
    let pairs = case
        .expected_rows
        .iter()
        .enumerate()
        .filter_map(|(row, expected)| {
            if !matches!(expected, ExpectedRow::Value) {
                return None;
            }
            Some((
                read(input, case.arguments[ordinal].array(), row),
                read(case.result_type, &samples.values, row),
            ))
        })
        .collect::<Vec<_>>();
    assert!(!pairs.is_empty());
    for &v in cuts {
        let lt = Range {
            low: Unbounded,
            high: Excluded(v),
        };
        let le = Range {
            low: Unbounded,
            high: Included(v),
        };
        let gt = Range {
            low: Excluded(v),
            high: Unbounded,
        };
        let ge = Range {
            low: Included(v),
            high: Unbounded,
        };
        let comparisons = [
            vec![Range::point(v)],
            vec![lt, gt],
            vec![lt],
            vec![le],
            vec![gt],
            vec![ge],
        ];
        for (index, comparison) in comparisons.into_iter().enumerate() {
            let projected = project(&bound, case.result_type, comparison).unwrap();
            assert_eq!(projected.value_type(), input);
            for &(x, y) in &pairs {
                let forward = compare(case.result_type, y, v);
                let reverse = compare(case.result_type, v, y);
                let expected = [
                    forward.is_eq(),
                    forward.is_ne(),
                    forward.is_lt(),
                    forward.is_le(),
                    forward.is_gt(),
                    forward.is_ge(),
                ][index];
                let flipped = [
                    reverse.is_eq(),
                    reverse.is_ne(),
                    reverse.is_gt(),
                    reverse.is_ge(),
                    reverse.is_lt(),
                    reverse.is_le(),
                ][index];
                assert_eq!(expected, flipped);
                assert_eq!(
                    contains(&projected, x),
                    expected,
                    "{:?} {unit:?} input {x:?}, output {y:?}, cut {v:?}, comparison {index}: {projected:?}",
                    call.function_id
                );
            }
        }
    }
    bound
}
