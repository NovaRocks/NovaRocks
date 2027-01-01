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
use arrow_array::{Array, Int32Array, ListArray, MapArray, UInt32Array};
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

/// Eight rows of three different argument tuples. Even rows feed the first
/// group, odd rows the second.
const TUPLES: [usize; ROWS] = [0, 0, 0, 2, 1, 2, 0, 2];

fn by_tuple(values: ArrayRef) -> ArrayRef {
    let rows = UInt32Array::from_iter_values(TUPLES.map(|tuple| tuple as u32));
    arrow_select::take::take(&values, &rows, None).unwrap()
}

/// One call of every aggregate that receives each argument tuple once.
fn once_per_tuple(distinct: bool) -> Vec<RequiredCall> {
    let ints = |values: [Option<i64>; 3]| by_tuple(Arc::new(Int64Array::from(values.to_vec())));
    let doubles =
        |values: [Option<f64>; 3]| by_tuple(Arc::new(Float64Array::from(values.to_vec())));
    let value = ints([Some(7), Some(5), None]);
    let measure = doubles([Some(7.0), Some(5.0), None]);
    // The first two tuples share their first member.
    let first = doubles([Some(1.0), Some(1.0), Some(2.0)]);
    let second = doubles([Some(2.0), Some(3.0), Some(5.0)]);
    let key = ints([Some(1), Some(1), Some(2)]);
    let limit = ints([Some(2), Some(3), Some(2)]);
    let three = ints([Some(3); 3]);
    let ten = ints([Some(10); 3]);
    let fraction = doubles([Some(0.4); 3]);
    let flag = by_tuple(Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        None,
    ])));
    let mut calls = vec![
        ("min", vec![&value, &three]),
        ("max", vec![&value, &three]),
        ("max", vec![&key, &limit]),
        ("min_n", vec![&value, &three]),
        ("max_n", vec![&value, &three]),
        ("count_if", vec![&flag]),
        ("covar_pop", vec![&first, &second]),
        ("covar_samp", vec![&first, &second]),
        ("approx_percentile", vec![&measure, &fraction]),
        ("approx_most_frequent", vec![&three, &value, &ten]),
    ];
    for name in [
        "variance",
        "var_samp",
        "var_pop",
        "stddev",
        "stddev_samp",
        "stddev_pop",
        "std",
        "variance_pop",
        "variance_samp",
    ] {
        calls.push((name, vec![&measure]));
    }
    calls
        .into_iter()
        .map(|(name, columns)| RequiredCall {
            distinct,
            ..nullable(name, &columns)
        })
        .collect()
}

fn nullable(name: &'static str, columns: &[&ArrayRef]) -> RequiredCall {
    RequiredCall {
        types: columns
            .iter()
            .map(|column| FunctionValueType::new(column.data_type().clone(), true))
            .collect(),
        ..required(name, columns)
    }
}

#[test]
fn each_group_updates_once_per_argument_tuple() {
    use AggregateKernelPhase::Single;
    // The third group stays empty. Rows skipped by the selection never count,
    // and the second batch repeats tuples of the first.
    let run = |call: &RequiredCall, batches: [&[usize]; 2]| {
        let groups = batches.map(|rows| rows.iter().map(|row| row % 2).collect::<Vec<_>>());
        let columns = call.columns.as_slice();
        let batches = [
            (columns, batches[0], groups[0].as_slice()),
            (columns, batches[1], groups[1].as_slice()),
        ];
        run_batches(&call.prepare(Single), &batches, 3)
    };
    let repeated: [&[usize]; 2] = [&[0, 1, 3], &[2, 4, 5, 6, 7]];
    let first_rows: [&[usize]; 2] = [&[0, 1, 3], &[4]];
    for (distinct, plain) in once_per_tuple(true).iter().zip(&once_per_tuple(false)) {
        let actual = run(distinct, repeated).to_data();
        assert_eq!(actual, run(plain, first_rows).to_data(), "{}", plain.name);
        assert_ne!(actual, run(plain, repeated).to_data(), "{}", plain.name);
    }
}

#[test]
fn only_calls_with_their_own_answer_to_repeats_offer_more_phases() {
    use AggregateKernelPhase::{Partial, Single};
    for call in once_per_tuple(true) {
        assert!(call.try_prepare(Partial).is_err(), "{}", call.name);
        let mut single = call.prepare(Single);
        single.prepare_local_stages(&Compile).unwrap();
        assert!(single.local_stages().is_none(), "{}", call.name);
    }
    let value: ArrayRef = Arc::new(Int64Array::from(vec![7, 7]));
    for (name, distinct) in [
        ("min", true),
        ("max", true),
        ("any_value", true),
        ("arbitrary", true),
        ("array_agg", true),
        // COUNT(DISTINCT), SUM(DISTINCT) and AVG(DISTINCT) bind these.
        ("multi_distinct_count", false),
        ("multi_distinct_sum", false),
        ("multi_distinct_avg", false),
    ] {
        let call = call(name, &value, distinct);
        call.prepare(Partial);
        let mut single = call.prepare(Single);
        single.prepare_local_stages(&Compile).unwrap();
        assert!(single.local_stages().is_some(), "{name}");
    }
}

/// Feed every row twice to one group and return its largest three values.
fn largest(handle: &PreparedAggregateHandle, host: &Arc<Host>) -> Result<ArrayRef, KernelFailure> {
    let kernel = |error: EvaluationFailure| match error {
        EvaluationFailure::Kernel(cause) => cause,
        other => panic!("unexpected value failure: {other:?}"),
    };
    let control = Control::default();
    let mut states =
        AggregateStateColumn::try_new(handle.clone(), host.clone(), NonZeroUsize::MIN)?;
    states.push(&control)?;
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values((0..200).chain(0..200)));
    let limits: ArrayRef = Arc::new(Int64Array::from(vec![3; 400]));
    let arguments = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&limits),
    ];
    let selection = Selection::all(400);
    let contract = handle.contract();
    let input =
        SelectedAggregateUpdateInput::try_new(contract, selection, &arguments, &[], &control)?;
    states
        .prepare_update_batch_evaluation(&[0; 400], input, &control)
        .map_err(kernel)?
        .run(&control)
        .map_err(kernel)?;
    assert_eq!(
        host.ledger.lock().unwrap().bytes,
        states.backing_bytes() + states.retained_heap_bytes()
    );
    states.emit_evaluation(&[0], 1, &control).map_err(kernel)
}

#[test]
fn seen_tuples_are_charged_to_the_group_and_released_with_it() {
    let int = FunctionValueType::new(DataType::Int64, true);
    let handle = RequiredCall {
        name: "max",
        types: vec![int.clone(), int],
        columns: vec![],
        distinct: true,
    }
    .prepare(AggregateKernelPhase::Single);
    let host = Arc::new(Host::default());
    let output = largest(&handle, &host).unwrap();
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    let expected = Int64Array::from(vec![199, 198, 197]);
    assert_eq!(output.value(0).to_data(), expected.to_data());
    let attempts = {
        let ledger = host.ledger.lock().unwrap();
        assert_eq!(ledger.bytes, 0);
        ledger.attempts
    };
    for stop in 0..attempts {
        let host = Arc::new(Host::default());
        let cause = KernelFailure::ResourceExhausted;
        arm_refusal(&host, stop, cause.clone());
        assert_eq!(largest(&handle, &host).unwrap_err(), cause, "{stop}");
        assert_eq!(host.ledger.lock().unwrap().bytes, 0, "{stop}");
    }
}
