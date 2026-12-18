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

use novarocks_expression_types::PhysicalCallRequest;
use novarocks_function_types::FunctionArgument;
use novarocks_physical_plan::testkit::call_requests::*;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::sync::{Arc, Mutex};

fn prefixes(
    call: impl Fn(&dyn PureCompileControl) -> Result<(), CallRequestError>,
    expected: Option<CallRequestError>,
) {
    let baseline = Control::default();
    assert_eq!(call(&baseline).err(), expected);
    let trace = baseline.trace.into_inner().unwrap();
    assert_eq!(trace.first(), Some(&(PHASE, 0)));
    assert!(trace.len() >= 2, "ordinary completion is required");
    for at in 1..=trace.len() {
        for cause in CAUSES {
            let control = Control {
                trace: Mutex::default(),
                stop: Some((at, cause.clone())),
            };
            assert_eq!(call(&control), Err(CallRequestError::Control(cause)));
            assert_eq!(*control.trace.lock().unwrap(), trace[..at]);
        }
    }
}
#[test]
fn created_request_table_clone_keeps_original_and_new_storage_after_fragment_exit() {
    use novarocks_scalar_types::{
        ValueSchemaCreation, ValueTypeStorageHold, ValueTypeStorageLifetime,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Hold(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Hold {}
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let original_drops = Arc::new(AtomicUsize::new(0));
    let new_drops = Arc::new(AtomicUsize::new(0));
    let source_storage = ValueTypeStorageLifetime::held(Arc::new(Hold(original_drops.clone())));
    let new_storage = ValueTypeStorageLifetime::held(Arc::new(Hold(new_drops.clone())));
    let trace = Mutex::new(Vec::new());
    let mut exact = |layout: std::alloc::Layout| {
        trace.lock().unwrap().push((true, layout.size()));
        Ok::<(), ()>(())
    };
    let mut opaque = |bytes: usize| {
        trace.lock().unwrap().push((false, bytes));
        Ok::<(), ()>(())
    };
    let mut creation = ValueSchemaCreation::new(new_storage, &mut exact, &mut opaque);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, PHASE).unwrap();
    let fragment = relation_fragment(7, vec![(1, vec![])])
        .with_call_requests_created_in(
            vec![(key(1), request(vec![]))],
            source_storage,
            &mut creation,
            &mut work,
        )
        .unwrap();
    work.finish().unwrap();
    let standalone = fragment.call_requests().clone();
    drop((fragment, creation));
    assert_eq!(original_drops.load(Ordering::SeqCst), 0);
    assert_eq!(new_drops.load(Ordering::SeqCst), 0);
    let trace = trace.into_inner().unwrap();
    assert_eq!(trace.iter().filter(|(exact, _)| *exact).count(), 2);
    assert_eq!(trace.iter().filter(|(exact, _)| !*exact).count(), 1);
    let expected = novarocks_scalar_types::owned_resources::btree::insertion_only::<
        PhysicalCallSite,
        PhysicalCallRequest,
    >(1)
    .unwrap();
    assert_eq!(
        trace.iter().find(|(exact, _)| !*exact).unwrap().1,
        expected.request_bytes_upper_bound
    );
    assert!(standalone.get(key(1)).is_some());
    drop(standalone);
    assert_eq!(original_drops.load(Ordering::SeqCst), 1);
    assert_eq!(new_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn created_request_table_returns_first_host_before_tree_or_arc_without_tail_control() {
    use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct HostControl(AtomicBool);
    impl PureCompileControl for HostControl {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            assert!(
                !self.0.load(Ordering::SeqCst),
                "control after original host refusal"
            );
            Ok(())
        }
    }
    for stop in 0..2 {
        let control = HostControl(AtomicBool::new(false));
        let mut work = CompileCheckpoints::try_new(&control, PHASE).unwrap();
        let failure: Arc<str> = Arc::from("actual caller refusal");
        let calls = AtomicUsize::new(0);
        let callback = |_: usize| {
            assert!(!control.0.load(Ordering::SeqCst));
            if calls.fetch_add(1, Ordering::SeqCst) == stop {
                control.0.store(true, Ordering::SeqCst);
                Err(failure.clone())
            } else {
                Ok(())
            }
        };
        let mut exact = |layout: std::alloc::Layout| callback(layout.size());
        let mut opaque = |bytes: usize| callback(bytes);
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        let result = relation_fragment(7, vec![(1, vec![])]).with_call_requests_created_in(
            vec![(key(1), request(vec![]))],
            ValueTypeStorageLifetime::pure(),
            &mut creation,
            &mut work,
        );
        let Err(CallRequestCreationFailure::Creator(actual)) = result else {
            panic!("host refusal was reclassified")
        };
        assert!(Arc::ptr_eq(&failure, &actual));
        assert_eq!(calls.load(Ordering::SeqCst), stop + 1);
    }
}
fn attach(
    source: &Fragment,
    entries: &[(PhysicalCallSite, PhysicalCallRequest)],
    control: &dyn PureCompileControl,
) -> Result<(), CallRequestError> {
    source
        .clone()
        .with_call_requests_observed(entries.to_vec(), control)
        .map(|_| ())
}

#[test]
fn static_requests_sparse_keys_duplicate_missing_extra_and_wrong_fragment_are_exact() {
    let source = relation_fragment(7, vec![(0, vec![]), (u32::MAX, vec![])]);
    let entries = vec![(key(0), request(vec![])), (key(u32::MAX), request(vec![]))];
    let attached = source
        .clone()
        .with_call_requests_observed(entries.clone(), &Control::default())
        .unwrap();
    assert_eq!(attached.call_requests().fragment(), FragmentId::new(7));
    assert_eq!(
        attached
            .call_requests()
            .entries()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![key(0), key(u32::MAX)]
    );
    let mut duplicate = entries.clone();
    duplicate.push(entries[0].clone());
    prefixes(
        |c| attach(&source, &duplicate, c),
        Some(CallRequestError::DuplicateDefinition(key(0))),
    );
    prefixes(
        |c| attach(&source, &entries[..1], c),
        Some(CallRequestError::MissingDefinition(key(u32::MAX))),
    );
    let mut extra = entries;
    extra.push((key(8), request(vec![])));
    prefixes(
        |c| attach(&source, &extra, c),
        Some(CallRequestError::ExtraDefinition),
    );
    let foreign = relation_fragment(8, vec![(0, vec![])]);
    prefixes(
        |c| attached.call_requests().validate_fragment(&foreign, c),
        Some(CallRequestError::WrongFragment),
    );
    // A static physical call site is not an expression invocation identity.
    prefixes(
        |c| attach(&source, &[(key(100), request(vec![]))], c),
        Some(CallRequestError::MissingDefinition(key(0))),
    );
}

#[test]
fn static_requests_relational_call_ordinal_is_not_aggregate_id_or_expression_use() {
    let source = aggregate_fragment();
    let NodeKind::Aggregate { calls, .. } = &source.nodes()[&NodeId::new(9)].kind else {
        unreachable!()
    };
    assert_eq!(calls[0].id, AggregateCallId::new(u32::MAX));
    assert_eq!(calls[1].id, AggregateCallId::new(7));
    let first = PhysicalCallSite::Aggregate {
        node: NodeId::new(9),
        call: 0,
    };
    let second = PhysicalCallSite::Aggregate {
        node: NodeId::new(9),
        call: 1,
    };
    let entries = vec![(first, request(vec![])), (second, request(vec![]))];
    prefixes(|c| attach(&source, &entries, c), None);
    for wrong in [
        PhysicalCallSite::Aggregate {
            node: NodeId::new(9),
            call: u32::MAX,
        },
        PhysicalCallSite::TopNState {
            node: NodeId::new(9),
            call: 1,
        },
        PhysicalCallSite::Aggregate {
            node: NodeId::new(10),
            call: 1,
        },
    ] {
        prefixes(
            |c| {
                attach(
                    &source,
                    &[(first, request(vec![])), (wrong, request(vec![]))],
                    c,
                )
            },
            Some(CallRequestError::MissingDefinition(second)),
        );
    }
}

#[test]
fn static_requests_wrong_channel_kind_arity_and_logical_count_refuse_with_ordinary_tail() {
    let source = relation_fragment(1, vec![(7, vec![integer(true)])]);
    for wrong in [
        request(vec![]),
        request(vec![value(integer(false)), value(integer(false))]),
        PhysicalCallRequest {
            json_path: None,
            logical_argument_count: 0,
            ..request(vec![value(integer(false))])
        },
    ] {
        prefixes(
            |c| attach(&source, &[(key(7), wrong.clone())], c),
            Some(CallRequestError::InvalidArgumentCount(key(7))),
        );
    }
    let lambda = request(vec![FunctionArgument::Lambda {
        parameter_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type: integer(true),
    }]);
    prefixes(
        |c| attach(&source, &[(key(7), lambda.clone())], c),
        Some(CallRequestError::ArgumentTypeMismatch(key(7))),
    );
    let empty = relation_fragment(8, vec![]);
    prefixes(|c| attach(&empty, &[], c), None);
    prefixes(
        |c| attach(&empty, &[(key(7), request(vec![]))], c),
        Some(CallRequestError::ExtraDefinition),
    );
}

#[test]
fn static_requests_window_logical_count_excludes_function_order_channels() {
    let source = ordered_window_fragment();
    let site = PhysicalCallSite::Window {
        node: NodeId::new(9),
        call: 0,
    };
    let original = PhysicalCallRequest {
        json_path: None,
        logical_argument_count: 1,
        ..request(vec![value(integer(false)), value(integer(false))])
    };
    prefixes(|c| attach(&source, &[(site, original.clone())], c), None);
    for logical_argument_count in [0, 2] {
        let wrong = PhysicalCallRequest {
            json_path: None,
            logical_argument_count,
            ..original.clone()
        };
        prefixes(
            |c| attach(&source, &[(site, wrong.clone())], c),
            Some(CallRequestError::InvalidArgumentCount(site)),
        );
    }
}
