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

//! One DISTINCT call gives the same answer however its phases are cut. Each
//! input row carries a hand-written class: equal letters are equal values.

use super::*;
use arrow_array::{Array, Int32Array, ListArray, MapArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Fields;

const ROWS: usize = 8;

struct Case {
    what: &'static str,
    values: ArrayRef,
    classes: [Option<char>; ROWS],
}

fn rows() -> Case {
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let (seven, x, y) = (Some(7), Some("x"), Some("y"));
    let present = [true, true, true, true, false, true, true, false];
    Case {
        what: "ROW with NULL fields",
        values: Arc::new(StructArray::new(
            fields,
            vec![
                Arc::new(Int32Array::from(vec![
                    seven, None, seven, None, None, None, None, None,
                ])),
                Arc::new(StringArray::from(vec![x, y, x, y, None, None, None, None])),
            ],
            Some(NullBuffer::from(present.to_vec())),
        )),
        // A row of NULLs is a value; a NULL row is not.
        classes: [
            Some('a'),
            Some('b'),
            Some('a'),
            Some('b'),
            None,
            Some('c'),
            Some('c'),
            None,
        ],
    }
}

fn floats() -> Case {
    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let other_nan = f64::from_bits(0xfff8_0000_0000_0002);
    Case {
        what: "DOUBLE zeros and NaN",
        values: Arc::new(Float64Array::from(vec![
            Some(nan),
            Some(-0.0),
            Some(0.0),
            Some(other_nan),
            None,
            Some(1.0),
            Some(-0.0),
            Some(1.0),
        ])),
        classes: [
            Some('n'),
            Some('z'),
            Some('z'),
            Some('n'),
            None,
            Some('1'),
            Some('z'),
            Some('1'),
        ],
    }
}

fn maps() -> Case {
    let entries: [&[(i32, Option<f64>)]; ROWS] = [
        &[(1, Some(10.0)), (2, None)],
        &[(2, None), (1, Some(10.0))],
        &[(1, None), (2, Some(10.0))],
        &[],
        &[],
        &[],
        &[(2, Some(10.0)), (1, None)],
        &[(1, Some(10.0)), (2, None)],
    ];
    let flat = entries.concat();
    let fields = Fields::from(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("value", DataType::Float64, true),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter_values(flat.iter().map(|e| e.0))),
        Arc::new(Float64Array::from_iter(flat.iter().map(|e| e.1))),
    ];
    let mut present = vec![true; ROWS];
    present[4] = false;
    Case {
        what: "MAP entry order",
        values: Arc::new(MapArray::new(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(fields.clone()),
                false,
            )),
            OffsetBuffer::from_lengths(entries.iter().map(|e| e.len())),
            StructArray::new(fields, columns, None),
            Some(NullBuffer::from(present)),
            false,
        )),
        classes: [
            Some('a'),
            Some('a'),
            Some('b'),
            Some('e'),
            None,
            Some('e'),
            Some('b'),
            Some('a'),
        ],
    }
}

fn call(name: &'static str, values: &ArrayRef, distinct: bool) -> RequiredCall {
    RequiredCall {
        name,
        types: vec![FunctionValueType::from_legacy_declared_projection(
            values.data_type().clone(),
            true,
        )],
        columns: vec![values.clone()],
        distinct,
    }
}

type Batch = (Vec<usize>, Vec<usize>);

/// Every way the engine may cut this unordered call, over the same arrivals.
fn layouts(call: &RequiredCall, first: &Batch, second: &Batch, groups: usize) -> Vec<ArrayRef> {
    use AggregateKernelPhase::{Final, Intermediate, Partial, Single};
    let columns = call.columns.as_slice();
    let read = |handle: &PreparedAggregateHandle, batches: &[&Batch]| {
        let batches = batches
            .iter()
            .map(|(rows, groups)| (columns, rows.as_slice(), groups.as_slice()))
            .collect::<Vec<_>>();
        run_batches(handle, &batches, groups)
    };
    let merge = |handle: &PreparedAggregateHandle, states: &[&ArrayRef]| {
        let rows = (0..groups).collect::<Vec<_>>();
        let states = states
            .iter()
            .map(|state| {
                (
                    std::slice::from_ref(*state),
                    rows.as_slice(),
                    rows.as_slice(),
                )
            })
            .collect::<Vec<_>>();
        run_batches(handle, &states, groups)
    };
    let mut single = call.prepare(Single);
    single.prepare_local_stages(&Compile).unwrap();
    let local = single.local_stages().expect("unordered DISTINCT stages");
    let (partial, last) = (call.prepare(Partial), call.prepare(Final));
    let intermediate = call.prepare(Intermediate);
    let left = read(&partial, &[first]);
    let right = read(&partial, &[second]);
    let empty = read(&partial, &[]);
    let joined = merge(&intermediate, &[&left, &empty]);
    let passed = merge(&intermediate, &[&right]);
    let local_left = read(local.partial(), &[first]);
    let local_right = read(local.partial(), &[second]);
    vec![
        read(&single, &[first, second]),
        merge(&last, &[&left, &empty, &right]),
        merge(&last, &[&joined, &passed]),
        merge(local.final_stage(), &[&local_left, &local_right]),
    ]
}

#[test]
fn distinct_results_do_not_depend_on_how_phases_are_cut() {
    for case in [rows(), floats(), maps()] {
        // The two batches overlap, so equal rows meet both in one state and
        // across merged states.
        for (filter, groups) in [
            ((|_| true) as fn(usize) -> bool, 1),
            (|row| row % 2 == 1, 1),
            (|row| row == 2, 1),
            (|row| row == 4, 1),
            (|_| false, 1),
            // The last group stays empty.
            (|_| true, 3),
        ] {
            let group = |row: usize| if groups == 1 { 0 } else { row % 2 };
            let batch = |rows: std::ops::Range<usize>| -> Batch {
                let rows = rows.filter(|&row| filter(row)).collect::<Vec<_>>();
                let groups = rows.iter().map(|&row| group(row)).collect();
                (rows, groups)
            };
            let (first, second) = (batch(0..6), batch(2..ROWS));
            let mut expected = vec![Vec::<usize>::new(); groups];
            for &row in first.0.iter().chain(&second.0) {
                let kept = &mut expected[group(row)];
                if !kept
                    .iter()
                    .any(|&other| case.classes[other] == case.classes[row])
                {
                    kept.push(row);
                }
            }

            let count = call("multi_distinct_count", &case.values, false);
            for output in layouts(&count, &first, &second, groups) {
                let output = output.as_any().downcast_ref::<Int64Array>().unwrap();
                let expected = expected
                    .iter()
                    .map(|rows| rows.iter().filter(|&&row| case.classes[row].is_some()))
                    .map(|rows| rows.count() as i64)
                    .collect::<Vec<_>>();
                assert_eq!(output.values(), expected.as_slice(), "{}", case.what);
            }

            for (name, distinct) in [("array_agg", true), ("array_agg_distinct", false)] {
                let array = call(name, &case.values, distinct);
                for output in layouts(&array, &first, &second, groups) {
                    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
                    for (group, rows) in expected.iter().enumerate() {
                        assert_eq!(output.is_null(group), rows.is_empty(), "{}", case.what);
                        if rows.is_empty() {
                            continue;
                        }
                        // Representatives keep their own bits and entry order.
                        let actual = output.value(group);
                        assert_eq!(actual.len(), rows.len(), "{} {name}", case.what);
                        for (index, &row) in rows.iter().enumerate() {
                            assert_eq!(
                                actual.slice(index, 1).to_data(),
                                case.values.slice(row, 1).to_data(),
                                "{} {name} row {row}",
                                case.what
                            );
                        }
                    }
                }
            }
        }
    }
}
