// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::FragmentCreationError;
use crate::testkit::creator::{Event, Factory, operation_quotes};
use novarocks_scalar_types::{MAX_UNOBSERVED_COMPILE_WORK, ValueSchemaCreationFactory};

// A validated physical cut can only route by its own unique layout key.
// Check missing and repeated inputs at the lookup boundary itself.
#[test]
fn routing_uses_first_root_position_and_reuses_one_temporary_table() {
    let factory = Factory::new();
    let mut scope = factory.begin_scope().unwrap();
    let mut work =
        CompileCheckpoints::try_new(&*factory.observations, CompilePhase::LowerProgram).unwrap();
    let a = ValueId::new(8);
    let b = ValueId::new(3);
    let mut root = RootPositions {
        values: &[b, a, b, a],
        index: RootIndex::Pending,
    };
    assert_eq!(
        root.routing_ordinal(a, Some(&mut scope), &mut work)
            .unwrap(),
        1
    );
    assert_eq!(
        root.first_ordinal(b, Some(&mut scope), &mut work).unwrap(),
        Some(0)
    );
    assert!(matches!(
        root.routing_ordinal(ValueId::new(55), Some(&mut scope), &mut work),
        Err(FragmentCreationError::Compile(
            FragmentCompileError::Invalid("routing-only value is outside root")
        ))
    ));
    assert_eq!(operation_quotes(&factory.observations.events()).len(), 1);
}

#[test]
fn interrupted_index_creation_keeps_the_original_error_and_no_partial_map() {
    let values = (0..601).map(ValueId::new).collect::<Vec<_>>();
    let mut root = RootPositions {
        values: &values,
        index: RootIndex::Pending,
    };
    let factory = Factory::new();
    let observations = &*factory.observations;
    let mut scope = factory.begin_scope().unwrap();
    let mut work = CompileCheckpoints::try_new(observations, CompilePhase::LowerProgram).unwrap();
    root.routing_ordinal(values[0], Some(&mut scope), &mut work)
        .unwrap();
    let events = observations.events();
    let scan = events
        .iter()
        .position(|event| matches!(event, Event::Control(_, MAX_UNOBSERVED_COMPILE_WORK)))
        .unwrap();
    let request = events
        .iter()
        .position(|event| matches!(event, Event::Exact(..)))
        .unwrap();
    for stop in [scan, request] {
        observations.start();
        let mut scope = factory.begin_scope().unwrap();
        let mut work =
            CompileCheckpoints::try_new(observations, CompilePhase::LowerProgram).unwrap();
        if stop == scan {
            *observations.control_stop.lock().unwrap() =
                Some((scan, CompileControlError::Cancelled));
        } else {
            *observations.control_stop.lock().unwrap() = None;
            *observations.request_stop.lock().unwrap() = Some(request);
        }
        let mut root = RootPositions {
            values: &values,
            index: RootIndex::Pending,
        };
        let result = root.routing_ordinal(values[0], Some(&mut scope), &mut work);
        if stop == scan {
            assert!(matches!(
                result,
                Err(FragmentCreationError::Control(
                    CompileControlError::Cancelled
                ))
            ));
        } else {
            let Err(FragmentCreationError::Creator(error)) = result else {
                panic!("missing creator refusal")
            };
            assert!(Arc::ptr_eq(&error.0, &factory.token));
        }
        assert!(matches!(root.index, RootIndex::Pending));
        assert_eq!(observations.events().len(), stop + 1);
    }
}
