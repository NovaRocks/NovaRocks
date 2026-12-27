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
