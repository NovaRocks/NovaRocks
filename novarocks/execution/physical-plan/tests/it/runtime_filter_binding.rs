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

use novarocks_physical_plan::testkit::runtime_filter_binding::legacy_v1_numbering;
use novarocks_physical_plan::testkit::runtime_filter_binding::{
    BROADCAST_FILTER, BROADCAST_FRAGMENT, PARTITIONED_CONSUMER_FRAGMENT, PARTITIONED_FILTER,
    PARTITIONED_PRODUCER_FRAGMENT, binding, numbered_plan, scan_node,
};
use novarocks_physical_plan::*;

#[test]
fn plan_numbering_crosses_fragments_in_id_order_like_v1() {
    use RuntimeFilterBindingRole::{Consumer, Producer};
    let plan = numbered_plan();
    let fragment = |id: u32| &plan.fragments()[&FragmentId::new(id)];
    let partitioned_join = fragment(PARTITIONED_PRODUCER_FRAGMENT).root();
    let broadcast_join = fragment(BROADCAST_FRAGMENT).root();
    let partitioned_scan = scan_node(fragment(PARTITIONED_CONSUMER_FRAGMENT));
    let broadcast_scan = scan_node(fragment(BROADCAST_FRAGMENT));

    let numbered = runtime_filter_bindings(&plan).unwrap();
    // The partitioned filter's two endpoints are not adjacent: fragment 412's
    // broadcast filter is numbered between them, so neither fragment could
    // derive its own identities without the other attachments.
    assert_eq!(
        numbered,
        [
            binding(
                1,
                PARTITIONED_FILTER,
                PARTITIONED_PRODUCER_FRAGMENT,
                partitioned_join,
                Producer
            ),
            binding(
                2,
                BROADCAST_FILTER,
                BROADCAST_FRAGMENT,
                broadcast_join,
                Producer
            ),
            binding(
                3,
                BROADCAST_FILTER,
                BROADCAST_FRAGMENT,
                broadcast_scan,
                Consumer(0)
            ),
            binding(
                4,
                PARTITIONED_FILTER,
                PARTITIONED_CONSUMER_FRAGMENT,
                partitioned_scan,
                Consumer(0)
            ),
        ]
    );
    assert_eq!(legacy_v1_numbering(&plan).unwrap(), numbered);

    // Every fragment's cuts carry exactly its slice, and validate alone.
    let cuts = derive_fragment_cuts(&plan).unwrap();
    for (id, fragment) in plan.fragments() {
        let expected = numbered
            .iter()
            .filter(|binding| binding.fragment == *id)
            .map(|b| b.binding_id)
            .collect::<Vec<_>>();
        assert_eq!(endpoint_ids(&cuts[id]), expected, "{}", id.get());
        assert_eq!(fragment_cuts(&plan, *id).unwrap(), cuts[id]);
        validate_fragment(fragment, &cuts[id]).unwrap();
    }
}

fn endpoint_ids(cuts: &FragmentCuts) -> Vec<std::num::NonZeroU32> {
    cuts.runtime_filters
        .iter()
        .flat_map(|f| {
            f.producer
                .iter()
                .map(|p| p.binding_id)
                .chain(f.consumers.iter().map(|c| c.binding_id))
        })
        .collect()
}

#[test]
fn binding_index_observes_the_first_failure_and_exports_original_global_ids() {
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Stop(AtomicBool);
    impl PureCompileControl for Stop {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if units == 0 {
                return Ok(());
            }
            assert!(!self.0.swap(true, Ordering::Relaxed));
            Err(CompileControlError::ResourceExhausted)
        }
    }
    let plan = numbered_plan();
    let stop = Stop(AtomicBool::new(false));
    let mut interrupted = CompileCheckpoints::try_new(&stop, CompilePhase::Validate).unwrap();
    assert!(matches!(
        FragmentCutDerivation::try_new_observed(&plan, &mut interrupted),
        Err(FragmentCutDerivationError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    let mut work =
        CompileCheckpoints::try_new(&testkit::package::Control, CompilePhase::Validate).unwrap();
    let index = FragmentCutDerivation::try_new_observed(&plan, &mut work).unwrap();
    let expected = runtime_filter_bindings(&plan).unwrap();
    for (&id, fragment) in plan.fragments().iter().rev() {
        let local = index.export(id, &mut work).unwrap().unwrap();
        assert_eq!(
            endpoint_ids(&local),
            expected
                .iter()
                .filter(|b| b.fragment == id)
                .map(|b| b.binding_id)
                .collect::<Vec<_>>()
        );
        assert_eq!(index.bindings(), expected);
        validate_fragment(fragment, &local).unwrap();
    }
    work.finish().unwrap();
}
