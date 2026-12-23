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
use crate::physical_properties_v2::PhysicalPropertyProjectionLimits;
use novarocks_scalar_types::{SemanticParameterId, SemanticParameterKey, SemanticParameterRef};
const SOURCE: usize = 64 * 1024 * 1024;
fn ceilings() -> NodeProjectionLimits {
    NodeProjectionLimits {
        max_input_nodes: usize::MAX,
        max_value_references: usize::MAX,
        max_list_items: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
        properties: PhysicalPropertyProjectionLimits {
            max_value_references: usize::MAX,
            max_allocation_requests: usize::MAX,
            max_allocation_request_bytes: usize::MAX,
            max_coexisting_source_and_request_bytes: usize::MAX,
            max_work: usize::MAX,
        },
    }
}
fn exact(f: NodeProjectionFacts) -> NodeProjectionLimits {
    let mut l = ceilings();
    l.max_input_nodes = f.input_node_count;
    l.max_value_references = f.value_reference_count;
    l.max_list_items = f.list_item_count;
    l.max_allocation_requests = f.allocation_requests_upper_bound;
    l.max_allocation_request_bytes = f.allocation_request_bytes_upper_bound;
    l.max_coexisting_source_and_request_bytes = f.coexisting_source_and_request_bytes_upper_bound;
    l.max_work = f.cumulative_work_upper_bound;
    l
}
fn footer<T>(work: CompileCheckpoints<'_>, result: Result<T, E>) -> Result<T, E> {
    if matches!(&result, Err(E::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn scope<T>(
    control: &TestControl,
    phase: CompilePhase,
    run: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let mut work = CompileCheckpoints::try_new(control, phase)?;
    let result = run(&mut work);
    footer(work, result)
}
fn trace(c: &TestControl) -> Vec<(CompilePhase, u32)> {
    c.events.lock().unwrap().clone()
}
fn causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}
fn prefixes<T>(phase: CompilePhase, mut run: impl FnMut(&TestControl) -> Result<T, E>) {
    let control = TestControl::default();
    let result = run(&control);
    let baseline = trace(&control);
    assert!(!baseline.is_empty());
    assert!(baseline.iter().all(|(p, _)| *p == phase));
    let success = result.is_ok();
    for at in 1..=baseline.len() {
        for cause in causes() {
            let c = TestControl {
                failure: Some((at, cause.clone())),
                events: Mutex::new(Vec::new()),
            };
            assert!(
                matches!(run(&c),Err(E::Control(actual)) if actual==cause),
                "success={success} callback={at} cause={cause:?}"
            );
            assert_eq!(trace(&c), baseline[..at]);
        }
    }
}
#[test]
fn calls_observed_reuses_actual_checked_fragment_and_all_nine_fields() {
    let mut f = relation_fixture(2, 0);
    f.calls[0].effects.environment = Box::from([SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::StatementStartUtc,
    }]);
    let calls = f.checked().unwrap();
    let control = TestControl::default();
    let (encoded, facts) = scope(&control, CompilePhase::Encode, |w| {
        encode_frozen_calls_observed(&calls, SOURCE, ceilings(), &mut |_| Ok(()), w)
    })
    .unwrap();
    assert_eq!(
        encoded,
        encode_relation_checked(&calls, &TestControl::default()).unwrap()
    );
    assert_eq!(facts.allocation_requests_upper_bound, 2);
    assert_eq!(facts.list_item_count, 3);
    let (decoded, _) = scope(&control, CompilePhase::Decode, |w| {
        decode_frozen_calls_observed(
            &f.fragment,
            &encoded,
            SOURCE,
            ceilings(),
            &mut |_| Ok(()),
            w,
        )
    })
    .unwrap();
    assert_eq!(decoded, calls);
    let fother = relation_fixture(1, u32::MAX);
    assert!(matches!(
        scope(&control, CompilePhase::Decode, |w| {
            decode_frozen_calls_observed(
                &fother.fragment,
                &encoded,
                SOURCE,
                ceilings(),
                &mut |_| Ok(()),
                w,
            )
        }),
        Err(E::Calls(FrozenCallError::InvalidSite))
    ));
    assert!(
        trace(&control)
            .iter()
            .any(|(p, _)| *p == CompilePhase::Decode)
    );
}
#[test]
fn semantic_projection_exact_and_under_live_axes_preserve_typed_numeric_origin() {
    let source = relation_fixture(2, 0).checked().unwrap();
    let c = TestControl::default();
    let (_, facts) = scope(&c, CompilePhase::Encode, |w| {
        encode_frozen_calls_observed(&source, SOURCE, ceilings(), &mut |_| Ok(()), w)
    })
    .unwrap();
    let e = exact(facts);
    scope(&c, CompilePhase::Encode, |w| {
        encode_frozen_calls_observed(&source, SOURCE, e, &mut |_| Ok(()), w)
    })
    .unwrap();
    // Two absence axes are truly zero. Each other actual component axis is live.
    assert_eq!((e.max_input_nodes, e.max_value_references), (0, 0));
    for axis in 0..5 {
        let mut l = e;
        match axis {
            0 => l.max_list_items -= 1,
            1 => l.max_allocation_requests -= 1,
            2 => l.max_allocation_request_bytes -= 1,
            3 => l.max_coexisting_source_and_request_bytes -= 1,
            _ => l.max_work -= 1,
        };
        assert!(matches!(
            scope(&c, CompilePhase::Encode, |w| encode_frozen_calls_observed(
                &source,
                SOURCE,
                l,
                &mut |_| Ok(()),
                w
            )),
            Err(E::Control(CompileControlError::ResourceExhausted))
        ));
    }
    assert!(matches!(
        scope(&c, CompilePhase::Encode, |w| encode_frozen_calls_observed(
            &source,
            0,
            ceilings(),
            &mut |_| Ok(()),
            w
        )),
        Err(E::InvalidShape(_))
    ));
}
#[test]
fn semantic_owned_small_success_and_ordinary_tails_keep_every_original_control_prefix() {
    let f = relation_fixture(1, 0);
    let calls = f.checked().unwrap();
    let (wire, _) = scope(&TestControl::default(), CompilePhase::Encode, |w| {
        encode_frozen_calls_observed(&calls, SOURCE, ceilings(), &mut |_| Ok(()), w)
    })
    .unwrap();
    prefixes(CompilePhase::Encode, |c| {
        scope(c, CompilePhase::Encode, |w| {
            encode_frozen_calls_observed(&calls, SOURCE, ceilings(), &mut |_| Ok(()), w)
        })
    });
    prefixes(CompilePhase::Decode, |c| {
        scope(c, CompilePhase::Decode, |w| {
            decode_frozen_calls_observed(&f.fragment, &wire, SOURCE, ceilings(), &mut |_| Ok(()), w)
        })
    });
    let mut bad = wire.clone();
    bad.entries[0].decimal_overflow_policy = None;
    prefixes(CompilePhase::Decode, |c| {
        scope(c, CompilePhase::Decode, |w| {
            decode_frozen_calls_observed(&f.fragment, &bad, SOURCE, ceilings(), &mut |_| Ok(()), w)
        })
    });
}
#[test]
fn semantic_known_root_requests_win_before_caller_pending_255_late_causes() {
    let f = relation_fixture(1, 0);
    let calls = f.checked().unwrap();
    let (wire, _) = scope(&TestControl::default(), CompilePhase::Encode, |w| {
        encode_frozen_calls_observed(&calls, SOURCE, ceilings(), &mut |_| Ok(()), w)
    })
    .unwrap();
    for cause in causes() {
        let c = TestControl {
            failure: Some((2, cause.clone())),
            events: Mutex::new(Vec::new()),
        };
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
        for _ in 0..255 {
            work.step().unwrap();
        }
        let mut l = ceilings();
        l.max_allocation_requests = 1;
        assert!(matches!(
            decode_frozen_calls_observed(&f.fragment, &wire, SOURCE, l, &mut |_| Ok(()), &mut work),
            Err(E::Control(CompileControlError::ResourceExhausted))
        ));
        assert_eq!(trace(&c), [(CompilePhase::Decode, 0)]);
    }
}
