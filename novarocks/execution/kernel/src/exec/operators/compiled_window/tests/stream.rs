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

use super::super::{
    history::{Binding, CallInput, Need},
    stream::{Arrival, Partition, Wait},
};
use super::*;
use crate::exec::chunk::typed_fixture::columns;
use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use crate::runtime::layout_probe::LayoutProbe;
use novarocks_functions::{
    WindowArgument, WindowClass, WindowHistory, WindowInputView, WindowSourceRow,
};
use novarocks_local_program::SlotId;

fn input() -> Chunk {
    let bytes = vec![b'X'; 64 * 1024];
    columns(
        &["v", "payload"],
        &[SlotId::new(1), SlotId::new(2)],
        &[
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Binary, false),
        ],
        vec![
            Arc::new(Int32Array::from(vec![9, 10, 11, 12, 13])),
            Arc::new(BinaryArray::from_iter_values([bytes.as_slice(); 5])),
        ],
        5,
    )
}

#[test]
fn pending_peer_and_lookahead_share_one_parked_head() {
    let mut wait = Wait::default();
    wait.include(WindowClass::Row { following: 2 });
    wait.include(WindowClass::Peer);
    let mut input = Arrival::new(4, input());
    let mut part = Partition::default();
    input.visit(&mut part, Boundary::Partition);
    input.visit(&mut part, Boundary::Same);
    input.visit(&mut part, Boundary::Same);
    assert!(!part.ready(0, wait));
    input.visit(&mut part, Boundary::Peer);
    assert!(part.ready(1, wait));
    assert!(!part.ready(2, wait));
    input.visit(&mut part, Boundary::Partition);
    assert!(input.parked && part.closed && part.ready(3, wait));
    assert_eq!(part.store.len(), 4);
    part.retire_peers(3, wait);
    assert!(part.group(0).is_none());
    assert_eq!(part.peer(3), (1, WindowRowRange { start: 3, end: 4 }));
    let mut next = Partition::default();
    input.resume(&mut next);
    assert!(input.exhausted());
    assert_eq!(
        next.store.original(0).unwrap(),
        WindowSourceRow { batch: 4, row: 4 }
    );
    wait.include(WindowClass::Row {
        following: u64::MAX,
    });
    assert!(!next.ready(0, wait));
    next.closed = true;
    assert!(next.ready(0, wait));
    assert!(!next.ready(1, wait));
}

#[test]
fn narrow_history_releases_the_wide_input_owner_and_preserves_source_rows() {
    let source = LayoutProbe::new("window input with wide sibling");
    let copies = LayoutProbe::new("window retained values");
    let error = Arc::new(RuntimeErrorState::default());
    let control = RuntimeKernelControl::new(error.clone());
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        copies.clone(),
        error,
    )
    .unwrap();
    let baseline = copies.current();
    let mut batch = input();
    batch.attach_test_source(&source);
    let wide = Arc::downgrade(&batch.columns()[1]);
    let mut part = Partition::default();
    for i in 1..5 {
        part.append(
            8,
            i,
            &batch,
            if i == 1 {
                Boundary::Partition
            } else {
                Boundary::Same
            },
        );
    }
    drop(batch);
    assert!(source.current() > 0);
    let mut need = [Need::default(), Need::default()];
    need[0].include(WindowHistory {
        from: Some(2),
        selected: None,
    });
    need[0].include(WindowHistory {
        from: None,
        selected: Some(0),
    });
    part.store
        .release(3, &need, factory.as_ref(), &control)
        .unwrap();
    assert!(wide.upgrade().is_some());
    part.store
        .release(4, &need, factory.as_ref(), &control)
        .unwrap();
    assert!(wide.upgrade().is_none());
    assert_eq!(source.current(), 0);
    assert!(copies.current() > baseline);
    let args = [Binding::Column(0), Binding::Column(1)];
    let view = CallInput {
        store: &part.store,
        arguments: &args,
        order: &[],
        frame: &[],
    };
    for i in [0, 2, 3] {
        let (values, index) = view.value(WindowArgument::Logical(0), i).unwrap();
        assert_eq!(
            values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(index),
            10 + i as i32
        );
        assert_eq!(
            view.source(i).unwrap(),
            WindowSourceRow {
                batch: 8,
                row: i + 1
            }
        );
    }
    assert!(view.value(WindowArgument::Logical(1), 3).is_err());
    assert!(view.value(WindowArgument::Logical(0), 1).is_err());
    part.store
        .release(
            4,
            &[Need::default(), Need::default()],
            factory.as_ref(),
            &control,
        )
        .unwrap();
    assert_eq!(copies.current(), baseline);
}

#[test]
fn history_preserves_physical_child_ranges_below_selected_nulls() {
    use arrow::array::{ListArray, NullArray, StringViewArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::Field;

    let error = Arc::new(RuntimeErrorState::default());
    let control = RuntimeKernelControl::new(error.clone());
    let copies = LayoutProbe::new("physical window history");
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        copies.clone(),
        error,
    )
    .unwrap();
    let baseline = copies.current();
    let children: [ArrayRef; 3] = [
        Arc::new(NullArray::new(5)),
        Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
        Arc::new(StringViewArray::from(vec![
            "keep the external view bytes";
            5
        ])),
    ];
    for child in children {
        let array = ListArray::new(
            Arc::new(Field::new("item", child.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 4, 5].into()),
            child,
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let batch = columns(
            &["v"],
            &[SlotId::new(1)],
            &[FunctionValueType::new(array.data_type().clone(), true)],
            vec![Arc::new(array)],
            3,
        );
        let mut part = Partition::default();
        part.store.append(5, 1, &batch);
        part.store.append(5, 2, &batch);
        drop(batch);
        // The first copy serves a frame. The second keeps its selected
        // NULL once the sliding reader no longer needs the second row.
        for (from, offsets) in [(Some(0), &[0, 3, 4][..]), (None, &[0, 3][..])] {
            let mut need = Need::default();
            need.include(WindowHistory {
                from,
                selected: Some(0),
            });
            part.store
                .release(2, &[need], factory.as_ref(), &control)
                .unwrap();
            let view = CallInput {
                store: &part.store,
                arguments: &[Binding::Column(0)],
                order: &[],
                frame: &[],
            };
            let (source, row) = view.value(WindowArgument::Logical(0), 0).unwrap();
            let values = source.as_any().downcast_ref::<ListArray>().unwrap();
            assert!(values.is_null(row));
            assert_eq!(values.value_offsets(), offsets);
            assert_eq!(
                view.source(0).unwrap(),
                WindowSourceRow { batch: 5, row: 1 }
            );
            if let Some(items) = values.values().as_any().downcast_ref::<StringViewArray>() {
                assert_eq!(items.value(2), "keep the external view bytes");
            }
        }
        drop(part);
        assert_eq!(copies.current(), baseline);
    }
}

#[test]
fn retired_sliding_segment_leaves_only_its_pinned_winners() {
    let error = Arc::new(RuntimeErrorState::default());
    let control = RuntimeKernelControl::new(error.clone());
    let copies = LayoutProbe::new("sliding history and prefix winners");
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        copies.clone(),
        error,
    )
    .unwrap();
    let baseline = copies.current();
    let wide = vec![b'X'; 64 * 1024];
    let values = BinaryArray::from_iter_values([b"x".as_slice(), b"a", &wide, b"z"]);
    let batch = columns(
        &["v"],
        &[SlotId::new(1)],
        &[FunctionValueType::new(DataType::Binary, false)],
        vec![Arc::new(values)],
        4,
    );
    let mut part = Partition::default();
    for row in 1..4 {
        part.store.append(7, row, &batch);
    }
    drop(batch);
    let need = |from| {
        let mut need = Need::default();
        for selected in [0, 2] {
            need.include(WindowHistory {
                from,
                selected: Some(selected),
            });
        }
        need
    };
    let value = |part: &Partition, row| {
        let view = CallInput {
            store: &part.store,
            arguments: &[Binding::Column(0)],
            order: &[],
            frame: &[],
        };
        view.value(WindowArgument::Logical(0), row)
            .map(|(v, _)| v.clone())
    };
    part.store
        .release(3, &[need(Some(0))], factory.as_ref(), &control)
        .unwrap();
    let previous = value(&part, 1).unwrap();
    assert_eq!(previous.len(), 3);
    let old = Arc::downgrade(&previous);
    part.store
        .release(3, &[need(Some(3))], factory.as_ref(), &control)
        .unwrap();
    assert!(value(&part, 1).is_err());
    assert_eq!(
        previous
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(1),
        wide
    );
    drop(previous);
    assert!(old.upgrade().is_none());
    for (p, expected) in [(0, b"a"), (2, b"z")] {
        let values = value(&part, p).unwrap();
        assert_eq!(values.len(), 1);
        let array = values.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(array.value_data(), expected);
        assert_eq!(
            part.store.original(p).unwrap(),
            WindowSourceRow {
                batch: 7,
                row: p + 1
            }
        );
    }
    drop(part);
    assert_eq!(copies.current(), baseline);
}

#[test]
fn constant_only_callback_retains_addresses_but_no_input_columns() {
    let error = Arc::new(RuntimeErrorState::default());
    let control = RuntimeKernelControl::new(error.clone());
    let factory = try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("callback positions"),
        error,
    )
    .unwrap();
    let mut part = Partition::default();
    let original = input();
    let weak = Arc::downgrade(&original.columns()[0]);
    for (batch, offset) in [(7, 3), (7, 4), (11, 0)] {
        part.store.append(batch, offset, &original);
        let end = part.store.len();
        part.store.remember_callback_sources(end);
        part.store
            .release(
                end,
                &[Need::default(), Need::default()],
                factory.as_ref(),
                &control,
            )
            .unwrap();
    }
    drop(original);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        part.store.original(1).unwrap(),
        WindowSourceRow { batch: 7, row: 4 }
    );
    assert_eq!(
        part.store.original(2).unwrap(),
        WindowSourceRow { batch: 11, row: 0 }
    );
}
