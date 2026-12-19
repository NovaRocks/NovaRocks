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
    PARTITIONED_PRODUCER_FRAGMENT, binding, cut, numbered_plan, scan_node,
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
                Producer(0)
            ),
            binding(
                2,
                BROADCAST_FILTER,
                BROADCAST_FRAGMENT,
                broadcast_join,
                Producer(0)
            ),
            binding(
                3,
                BROADCAST_FILTER,
                BROADCAST_FRAGMENT,
                broadcast_join,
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
            .map(RuntimeFilterBinding::cut)
            .collect::<Vec<_>>();
        assert_eq!(&*cuts[id].runtime_filter_bindings, expected, "{}", id.get());
        assert_eq!(fragment_cuts(&plan, *id).unwrap(), cuts[id]);
        validate_fragment(fragment, &cuts[id]).unwrap();
    }
}

#[test]
fn local_cut_law_refuses_every_binding_table_but_the_plan_slice() {
    use RuntimeFilterBindingRole::{Consumer, Producer};
    let plan = numbered_plan();
    let id = FragmentId::new(BROADCAST_FRAGMENT);
    let fragment = &plan.fragments()[&id];
    let valid = fragment_cuts(&plan, id).unwrap();
    assert_eq!(
        &*valid.runtime_filter_bindings,
        [
            cut(2, BROADCAST_FILTER, Producer(0)),
            cut(3, BROADCAST_FILTER, Consumer(0)),
        ]
    );
    validate_fragment(fragment, &valid).unwrap();
    let path = "fragments[412].cuts.runtime_filter_bindings";
    let cases: [(&str, Vec<RuntimeFilterBindingCut>, &str, &str); 10] = [
        (
            "missing",
            vec![cut(2, BROADCAST_FILTER, Producer(0))],
            "",
            "local consumer 0 of runtime filter 410 has no binding",
        ),
        (
            "extra remote endpoint",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(3, BROADCAST_FILTER, Consumer(0)),
                cut(4, PARTITIONED_FILTER, Producer(0)),
            ],
            "[2]",
            "runtime-filter binding names producer 0 of runtime filter 101, which the fragment cuts do not define",
        ),
        (
            "extra undefined endpoint",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(3, BROADCAST_FILTER, Consumer(0)),
                cut(4, BROADCAST_FILTER, Consumer(1)),
            ],
            "[2]",
            "runtime-filter binding names consumer 1 of runtime filter 410, which the fragment cuts do not define",
        ),
        (
            "duplicate identity",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(2, BROADCAST_FILTER, Consumer(0)),
            ],
            "[1]",
            "runtime-filter binding identity 2 is not unique",
        ),
        (
            "wrong role",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(3, BROADCAST_FILTER, Producer(0)),
            ],
            "[1]",
            "local producer 0 of runtime filter 410 has more than one binding",
        ),
        (
            "wrong role leaves its endpoint unbound",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(3, BROADCAST_FILTER, Producer(0)),
            ],
            "",
            "local consumer 0 of runtime filter 410 has no binding",
        ),
        (
            "unnumbered identity",
            vec![
                cut(0, BROADCAST_FILTER, Producer(0)),
                cut(1, BROADCAST_FILTER, Consumer(0)),
            ],
            "[0]",
            "runtime-filter binding identity 0 is never numbered",
        ),
        (
            "out of numbering order",
            vec![
                cut(2, BROADCAST_FILTER, Consumer(0)),
                cut(3, BROADCAST_FILTER, Producer(0)),
            ],
            "[0]",
            "runtime-filter binding is out of numbering order: expected producer 0 of runtime filter 410",
        ),
        (
            "swapped identities",
            vec![
                cut(3, BROADCAST_FILTER, Producer(0)),
                cut(2, BROADCAST_FILTER, Consumer(0)),
            ],
            "[1]",
            "runtime-filter binding identities of one fragment are not consecutive",
        ),
        (
            "gap",
            vec![
                cut(2, BROADCAST_FILTER, Producer(0)),
                cut(4, BROADCAST_FILTER, Consumer(0)),
            ],
            "[1]",
            "runtime-filter binding identities of one fragment are not consecutive",
        ),
    ];
    for (name, bindings, suffix, message) in cases {
        let mut tampered = valid.clone();
        tampered.runtime_filter_bindings = bindings.into_boxed_slice();
        let errors = validate_fragment(fragment, &tampered).unwrap_err();
        let expected_path = format!("{path}{suffix}");
        assert!(
            errors
                .errors()
                .iter()
                .any(|error| error.path() == expected_path && error.message() == message),
            "{name}: {errors}"
        );
    }

    // A remote endpoint of a filter the fragment does carry is named as such.
    let producer_fragment = FragmentId::new(PARTITIONED_PRODUCER_FRAGMENT);
    let mut remote = fragment_cuts(&plan, producer_fragment).unwrap();
    assert_eq!(
        &*remote.runtime_filter_bindings,
        [cut(1, PARTITIONED_FILTER, Producer(0))]
    );
    remote.runtime_filter_bindings = Box::from([
        cut(1, PARTITIONED_FILTER, Producer(0)),
        cut(2, PARTITIONED_FILTER, Consumer(0)),
    ]);
    let errors = validate_fragment(&plan.fragments()[&producer_fragment], &remote).unwrap_err();
    assert!(
        errors.errors().iter().any(|error| error.path()
            == "fragments[101].cuts.runtime_filter_bindings[1]"
            && error.message()
                == "runtime-filter binding names remote consumer 0 of runtime filter 101 in fragment 900"),
        "{errors}"
    );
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
        Err(CompileControlError::ResourceExhausted)
    ));
    let mut work =
        CompileCheckpoints::try_new(&testkit::package::Control, CompilePhase::Validate).unwrap();
    let index = FragmentCutDerivation::try_new_observed(&plan, &mut work)
        .unwrap()
        .unwrap();
    let expected = runtime_filter_bindings(&plan).unwrap();
    for (&id, fragment) in plan.fragments().iter().rev() {
        let local = index.export(id, &mut work).unwrap().unwrap();
        assert_eq!(
            index.runtime_filter_bindings(id),
            expected
                .iter()
                .filter(|b| b.fragment == id)
                .map(|b| b.cut())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            local.runtime_filter_bindings.as_ref(),
            index.runtime_filter_bindings(id)
        );
        validate_fragment(fragment, &local).unwrap();
    }
    work.finish().unwrap();
}
