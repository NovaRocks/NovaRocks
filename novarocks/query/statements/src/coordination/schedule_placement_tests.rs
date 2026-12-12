// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use novarocks_physical_plan::{FragmentId, StagePlacementPolicy as Placement};

// Pure scheduling needs no cluster process. These facts use the same actual
// schedule/edge author as production and independent expected widths.
fn independently_placed_write(work: BackendScanWork) -> ExecutionSchedulingFacts {
    let mut plan = scan_edge_inputs(work);
    plan.execution_anchor_fragment_id = 4;
    plan.topological_fragment_order = vec![1, 2, 3, 4];
    plan.fragments[1].placement = Placement::Spread {
        max_instances: NonZeroU32::new(3),
    };
    plan.fragments.push(FragmentSchedulingFacts {
        required_catalogs: Default::default(),
        fragment_id: 3,
        placement: Placement::Spread {
            max_instances: NonZeroU32::new(2),
        },
        scans: Vec::new(),
    });
    plan.fragments.push(FragmentSchedulingFacts {
        required_catalogs: Default::default(),
        fragment_id: 4,
        placement: Placement::Singleton,
        scans: Vec::new(),
    });
    plan.edges = [(1, 2, false), (1, 3, true), (2, 4, false), (3, 4, false)]
        .into_iter()
        .enumerate()
        .map(|(index, (source, target, hash))| SchedulingEdgeFacts {
            edge_id: ExchangeEdgeId::new(index as u32 + 1).unwrap(),
            source_fragment_id: source,
            target_fragment_id: target,
            target_exchange_node_id: index as i32,
            stream_kind: if target == 4 {
                SchedulingStreamKind::Gather
            } else if hash {
                SchedulingStreamKind::Partitioned
            } else {
                SchedulingStreamKind::Other
            },
            hash_partitioned: hash,
        })
        .collect();
    plan
}

fn place(
    plan: &ExecutionSchedulingFacts,
    backends: &[WorkerProcessId],
) -> Result<AttemptSchedule, AttemptScheduleError> {
    build_attempt_schedule(
        execution(7),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backends,
        plan,
        #[cfg(novarocks_dev_controls)]
        Ok(None),
    )
}

fn widths(schedule: &AttemptSchedule) -> Vec<usize> {
    schedule
        .fragments()
        .iter()
        .map(|f| f.tasks().len())
        .collect()
}

#[test]
fn independent_writer_widths_ignore_source_width_and_registry_order() {
    let live = backends(4);
    for source_units in [1, 4] {
        let plan = independently_placed_write(BackendScanWork::FrozenUnits {
            count: NonZeroUsize::new(source_units).unwrap(),
        });
        let first = place(&plan, &live).unwrap();
        assert_eq!(widths(&first), [source_units, 3, 2, 1]);
        let mut reversed = live.clone();
        reversed.reverse();
        let second = place(&plan, &reversed).unwrap();
        assert_eq!(widths(&second), [source_units, 3, 2, 1]);
        for (left, right) in first.fragments().iter().zip(second.fragments()) {
            assert_eq!(
                left.tasks()
                    .iter()
                    .map(|t| t.identity().worker_process_id())
                    .collect::<Vec<_>>(),
                right
                    .tasks()
                    .iter()
                    .map(|t| t.identity().worker_process_id())
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(first.edges()[0].producers().len(), source_units);
        assert_eq!(first.edges()[0].destinations().len(), 3);
        assert_eq!(first.edges()[1].destinations().len(), 2);
    }
}

#[test]
fn empty_work_and_one_backend_keep_all_required_end_participants() {
    let mut plan = independently_placed_write(BackendScanWork::Empty);
    assert_eq!(widths(&place(&plan, &backends(4)).unwrap()), [1, 3, 2, 1]);
    assert_eq!(widths(&place(&plan, &backends(1)).unwrap()), [1, 1, 1, 1]);
    plan.fragments[1].placement = Placement::Spread {
        max_instances: None,
    };
    assert_eq!(widths(&place(&plan, &backends(4)).unwrap()), [1, 4, 2, 1]);
}

#[test]
fn follow_sources_reads_only_the_explicit_predecessor_set() {
    let mut plan = independently_placed_write(BackendScanWork::Empty);
    plan.fragments.push(FragmentSchedulingFacts {
        required_catalogs: Default::default(),
        fragment_id: 5,
        placement: Placement::FollowSources {
            sources: Box::from([FragmentId::new(3)]),
        },
        scans: Vec::new(),
    });
    plan.topological_fragment_order = vec![1, 2, 3, 5, 4];
    for source in [2, 3] {
        plan.edges.push(SchedulingEdgeFacts {
            edge_id: ExchangeEdgeId::new(plan.edges.len() as u32 + 1).unwrap(),
            source_fragment_id: source,
            target_fragment_id: 5,
            target_exchange_node_id: 10 + source as i32,
            stream_kind: SchedulingStreamKind::Partitioned,
            hash_partitioned: true,
        });
    }
    let schedule = place(&plan, &backends(4)).unwrap();
    assert_eq!(widths(&schedule), [1, 3, 2, 1, 2]);
    plan.fragments[4].placement = Placement::FollowSources {
        sources: Box::from([FragmentId::new(2), FragmentId::new(3)]),
    };
    assert_eq!(
        widths(&place(&plan, &backends(4)).unwrap()),
        [1, 3, 2, 1, 3]
    );
}

#[test]
fn conflicting_stage_policies_refuse_instead_of_silently_overriding_width() {
    let original = independently_placed_write(BackendScanWork::Empty);
    let live = backends(4);
    let mut plan = original.clone();
    plan.fragments[3].placement = Placement::Spread {
        max_instances: NonZeroU32::new(1),
    };
    assert!(
        place(&plan, &live)
            .unwrap_err()
            .to_string()
            .contains("anchor must declare singleton")
    );
    plan = original.clone();
    plan.edges[0].stream_kind = SchedulingStreamKind::Gather;
    assert!(
        place(&plan, &live)
            .unwrap_err()
            .to_string()
            .contains("gather input conflicts")
    );
    plan = original.clone();
    plan.fragments[1].placement = Placement::ScanWork;
    assert!(
        place(&plan, &live)
            .unwrap_err()
            .to_string()
            .contains("requires a declared scan")
    );
    for sources in [
        vec![],
        vec![FragmentId::new(1), FragmentId::new(1)],
        vec![FragmentId::new(3)],
    ] {
        plan = original.clone();
        plan.fragments[1].placement = Placement::FollowSources {
            sources: sources.into_boxed_slice(),
        };
        assert!(place(&plan, &live).is_err());
    }
    plan = original;
    plan.topological_fragment_order = vec![2, 1, 3, 4];
    assert!(
        place(&plan, &live)
            .unwrap_err()
            .to_string()
            .contains("topological fragment order")
    );
}

fn catalog(name: &str, version: u8) -> CatalogHandle {
    use novarocks_connector_types::{CatalogVersion, ConnectorInstanceId};

    CatalogHandle::new(
        ConnectorInstanceId::try_from_canonical(name).unwrap(),
        CatalogVersion::from_bytes([version; 32]),
    )
}

fn catalog_backend(
    index: usize,
    manifest: Option<(CatalogManagementMode, &[CatalogHandle])>,
    verified: bool,
) -> crate::api::LiveWorkerTarget {
    use crate::api::LiveWorkerTarget;
    use novarocks_execution_types::{
        AdmissionEpochCapability, CatalogManifest, CatalogManifestCommitment,
        CatalogManifestProgress, CatalogManifestReader, RuntimeEndpoint, WorkerProcessDescriptor,
    };

    let process = novarocks_cluster_types::testkit::worker_process_id();
    let descriptor = WorkerProcessDescriptor::try_new(
        process,
        RuntimeEndpoint::new("endpoint.test.invalid", 7900).unwrap(),
        RuntimeEndpoint::new("control.test.invalid", 7901).unwrap(),
        "deployment",
        "build",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        4,
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap();
    let epoch = AdmissionEpochCapability::try_from_bytes([0x61; 16]).unwrap();
    let Some((mode, handles)) = manifest else {
        assert!(!verified);
        return LiveWorkerTarget::new(index, descriptor, epoch);
    };
    let manifest = CatalogManifest::try_from_handles(handles.iter().cloned()).unwrap();
    let descriptor = descriptor
        .with_catalog_manifest(CatalogManifestCommitment::new(mode, manifest.root()))
        .unwrap();
    let target = LiveWorkerTarget::new(index, descriptor, epoch);
    if !verified {
        return target;
    }
    let page = manifest.page(process, 0, 4096).unwrap();
    let CatalogManifestProgress::Verified(verified) =
        CatalogManifestReader::new(process, manifest.root())
            .accept_page(page)
            .unwrap()
    else {
        panic!("a small manifest fits a single page");
    };
    target.with_catalog_manifest(Arc::new(verified)).unwrap()
}

fn catalog_placement(
    mode: CatalogManagementMode,
    plan: &ExecutionSchedulingFacts,
    targets: &[crate::api::LiveWorkerTarget],
) -> Result<AttemptSchedule, AttemptScheduleError> {
    let eligible_backends: Vec<_> = targets
        .iter()
        .map(|target| target.process_id().unwrap())
        .collect();
    build_attempt_schedule_with_catalogs(
        execution(7),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        &eligible_backends,
        plan,
        Some(CatalogPlacementFacts::new(mode, targets)),
        #[cfg(novarocks_dev_controls)]
        Ok(None),
    )
}

fn processes(schedule: &AttemptSchedule, fragment_id: u32) -> BTreeSet<WorkerProcessId> {
    schedule
        .fragments()
        .iter()
        .find(|fragment| fragment.fragment_id == fragment_id)
        .unwrap()
        .tasks()
        .iter()
        .map(|task| task.identity().worker_process_id())
        .collect()
}

#[test]
fn static_scan_and_writer_use_exact_compatible_sets() {
    let alpha = catalog("alpha", 1);
    let beta = catalog("beta", 2);
    let alpha_old = catalog("alpha", 0);
    let mode = CatalogManagementMode::Static;
    let targets = [
        catalog_backend(0, Some((mode, std::slice::from_ref(&alpha))), true),
        catalog_backend(1, Some((mode, std::slice::from_ref(&beta))), true),
        catalog_backend(2, Some((mode, &[alpha_old, beta.clone()])), true),
        catalog_backend(3, Some((mode, std::slice::from_ref(&alpha))), false),
        catalog_backend(4, Some((CatalogManagementMode::DevMemory, &[])), true),
        catalog_backend(5, None, false),
    ];
    let process = |index: usize| targets[index].process_id().unwrap();
    let mut plan = independently_placed_write(BackendScanWork::RuntimeSplits {
        placement: RuntimeSplitPlacement::Spread,
    });
    plan.fragments[0].required_catalogs.insert(alpha.clone());
    plan.fragments[1].required_catalogs.insert(beta.clone());
    plan.fragments[3].required_catalogs.insert(alpha.clone());
    let placed = catalog_placement(mode, &plan, &targets).unwrap();
    assert_eq!(widths(&placed), [1, 2, 2, 1]);
    assert_eq!(processes(&placed, 1), BTreeSet::from([process(0)]));
    assert_eq!(
        processes(&placed, 2),
        BTreeSet::from([process(1), process(2)])
    );
    assert_eq!(processes(&placed, 4), BTreeSet::from([process(0)]));
    assert!(processes(&placed, 3).is_subset(&BTreeSet::from([process(0), process(1), process(2)])));
    assert_eq!(placed.edges()[0].producers().len(), 1);
    assert_eq!(placed.edges()[0].destinations().len(), 2);
    assert_eq!(placed.edges()[1].destinations().len(), 2);

    // A scan with a writer-layout binding consumes both versions in one Task.
    plan.fragments[0].required_catalogs.insert(beta);
    let error = catalog_placement(mode, &plan, &targets)
        .unwrap_err()
        .into_query_error();
    let failure = error.execution_failure().unwrap();
    assert_eq!(
        failure.fact(),
        QueryFailureReason::NoNodesAvailable.failure_fact()
    );
    assert_eq!(failure.site(), ExecutionFailureSite::Coordinator);
    assert!(
        error
            .message()
            .contains("Required catalogs: [\"alpha\", \"beta\"]")
    );
    for index in 0..targets.len() {
        assert!(error.message().contains(&process(index).to_string()));
    }
}

#[test]
fn follow_sources_preserves_explicit_width_across_disjoint_catalog_sets() {
    let alpha = catalog("alpha", 1);
    let beta = catalog("beta", 2);
    let mode = CatalogManagementMode::Static;
    let targets = [
        catalog_backend(0, Some((mode, std::slice::from_ref(&alpha))), true),
        catalog_backend(1, Some((mode, std::slice::from_ref(&alpha))), true),
        catalog_backend(2, Some((mode, std::slice::from_ref(&beta))), true),
        catalog_backend(3, Some((mode, std::slice::from_ref(&beta))), true),
    ];
    let process = |index: usize| targets[index].process_id().unwrap();
    let mut plan = independently_placed_write(BackendScanWork::RuntimeSplits {
        placement: RuntimeSplitPlacement::Spread,
    });
    plan.fragments[0].required_catalogs.insert(alpha);
    plan.fragments[1].required_catalogs.insert(beta);
    plan.fragments[1].placement = Placement::FollowSources {
        sources: Box::from([FragmentId::new(1)]),
    };
    let placed = catalog_placement(mode, &plan, &targets).unwrap();
    assert_eq!(widths(&placed), [2, 2, 2, 1]);
    assert_eq!(
        processes(&placed, 1),
        BTreeSet::from([process(0), process(1)])
    );
    assert_eq!(
        processes(&placed, 2),
        BTreeSet::from([process(2), process(3)])
    );
    assert_eq!(placed.edges()[0].producers().len(), 2);
    assert_eq!(placed.edges()[0].destinations().len(), 2);

    let error = catalog_placement(mode, &plan, &targets[..3])
        .unwrap_err()
        .into_query_error();
    assert_eq!(
        error.execution_failure().unwrap().fact(),
        QueryFailureReason::NoNodesAvailable.failure_fact()
    );
    assert!(
        error
            .message()
            .contains("Fragment 2 requires 2 backend(s), but 1 match")
    );
    assert!(error.message().contains("Required catalogs: [\"beta\"]"));
    assert!(error.message().contains(&process(0).to_string()));
    assert!(error.message().contains(&process(1).to_string()));
    assert!(!error.message().contains(&process(2).to_string()));
}

#[test]
fn development_placement_requires_the_mode_and_complete_manifest_even_for_compute() {
    let alpha = catalog("alpha", 1);
    let dynamic = CatalogManagementMode::DevMemory;
    let targets = [
        catalog_backend(0, Some((dynamic, &[])), true),
        catalog_backend(1, Some((dynamic, &[])), false),
        catalog_backend(
            2,
            Some((CatalogManagementMode::Static, std::slice::from_ref(&alpha))),
            true,
        ),
        catalog_backend(3, None, false),
    ];
    let allowed = targets[0].process_id().unwrap();
    let mut plan = independently_placed_write(BackendScanWork::Empty);
    plan.fragments[0].required_catalogs.insert(alpha);
    let placed = catalog_placement(dynamic, &plan, &targets).unwrap();
    assert_eq!(widths(&placed), [1, 1, 1, 1]);
    for fragment in &plan.fragments {
        assert_eq!(
            processes(&placed, fragment.fragment_id),
            BTreeSet::from([allowed])
        );
    }
    plan.fragments[0].required_catalogs.clear();
    for targets in [&targets[1..], &targets[..0]] {
        let error = catalog_placement(dynamic, &plan, targets)
            .unwrap_err()
            .into_query_error();
        assert_eq!(
            error.execution_failure().unwrap().fact(),
            QueryFailureReason::NoNodesAvailable.failure_fact()
        );
    }
}
