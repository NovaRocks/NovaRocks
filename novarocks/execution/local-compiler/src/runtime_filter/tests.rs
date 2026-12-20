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

//! Mutate raw producer and consumer sites after package validation to reach the internal planners.

use crate::testkit::runtime_filter::*;
use crate::testkit::scan::{FixtureControl, int64};
use crate::{FragmentCompileError, FragmentCreationError};
use arrow_schema::DataType;
use novarocks_physical_plan::{FragmentPackage, *};
use novarocks_scalar_types::CompilePhase;

fn raw_site_refusal(
    package: &FragmentPackage,
    producer: bool,
    change: impl FnOnce(&mut RuntimeFilter),
) -> FragmentCompileError {
    let mut filter = package.cuts().runtime_filters[0].clone();
    change(&mut filter);
    let binding = package
        .cuts()
        .runtime_filter_bindings
        .iter()
        .find(|binding| {
            matches!(
                (producer, binding.role),
                (true, RuntimeFilterBindingRole::Producer(0))
                    | (false, RuntimeFilterBindingRole::Consumer(0))
            )
        })
        .unwrap();
    let mut planned = crate::runtime_filter::PlannedRuntimeFilters::default();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &FixtureControl,
        CompilePhase::LowerProgram,
    )
    .unwrap();
    let result = if producer {
        crate::runtime_filter::plan_producer::<std::convert::Infallible, crate::creation::NoFactory>(
            package,
            &filter,
            binding,
            0,
            &mut planned,
            None,
            None,
            &mut work,
        )
    } else {
        crate::runtime_filter::plan_consumer::<std::convert::Infallible, crate::creation::NoFactory>(
            package,
            &filter,
            binding,
            0,
            &mut planned,
            None,
            None,
            &mut work,
        )
    };
    match result {
        Err(FragmentCreationError::Compile(error)) => error,
        Err(other) => panic!("expected a compile refusal, got {other:?}"),
        Ok(()) => panic!("inconsistent endpoint was accepted"),
    }
}
fn invalid_site(
    package: &FragmentPackage,
    producer: bool,
    change: impl FnOnce(&mut RuntimeFilter),
    expected: &'static str,
) {
    assert!(
        matches!(raw_site_refusal(package, producer, change), FragmentCompileError::Invalid(actual) if actual == expected)
    );
}

#[test]
fn membership_contract_inconsistencies_are_invalid_at_their_actual_authors() {
    let scan = broadcast(Rf::blocking());
    invalid_site(
        &scan,
        true,
        |f| f.lifecycle = RuntimeFilterLifecycle::MonotonicUpdates,
        "membership runtime filter requires complete-once lifecycle",
    );
    invalid_site(
        &scan,
        true,
        |f| f.reduction = RuntimeFilterReduction::UnionOrderedHull,
        "membership runtime filter requires set-union reduction",
    );
    invalid_site(
        &scan,
        true,
        |f| {
            f.producers[0].endpoint.node = SCAN;
            f.equality_witnesses[0].join = SCAN;
        },
        "runtime-filter producer outside a hash join",
    );
    invalid_site(
        &scan,
        true,
        |f| f.equality_witnesses[0].domain_side = JoinSide::Left,
        "runtime-filter witness domain side differs from the join build side",
    );
    invalid_site(
        &scan,
        true,
        |f| f.producers[0].apply_point = RuntimeFilterApplyPoint::NodeOutput,
        "runtime-filter producer apply point other than its join build input",
    );
    invalid_site(
        &scan,
        true,
        |f| {
            let RuntimeFilterDomain::Membership { ty, .. } = &mut f.domain else {
                unreachable!()
            };
            *ty = ValueType::new(DataType::Int32, false);
        },
        "runtime-filter build key type differs from its membership type",
    );
    invalid_site(
        &scan,
        true,
        |f| {
            let RuntimeFilterDomain::Membership { null_semantics, .. } = &mut f.domain else {
                unreachable!()
            };
            *null_semantics = RuntimeFilterNullSemantics::NullSafeEqual;
        },
        "runtime-filter NULL semantics differ from the join key equality",
    );
    invalid_site(
        &scan,
        false,
        |f| f.consumers[0].apply_point = RuntimeFilterApplyPoint::NodeOutput,
        "runtime-filter consumer at a node input or output",
    );
    for activation in [
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::RowGroup,
        },
        RuntimeFilterConsumerActivation::NonBlockingLive {
            late_apply: LateApplyGranularity::File,
        },
    ] {
        invalid_site(
            &scan,
            false,
            |f| f.consumers[0].activation = activation,
            "membership late application requires Row or Batch granularity",
        );
    }
    let capability_sets: [Box<[RuntimeFilterArtifactCapability]>; 3] = [
        Box::from([]),
        Box::from([
            RuntimeFilterArtifactCapability::Membership,
            RuntimeFilterArtifactCapability::Membership,
            RuntimeFilterArtifactCapability::EmptyDomain,
        ]),
        Box::from([
            RuntimeFilterArtifactCapability::EmptyDomain,
            RuntimeFilterArtifactCapability::Membership,
        ]),
    ];
    for caps in capability_sets {
        invalid_site(
            &scan,
            false,
            |f| f.consumers[0].capabilities = caps,
            "membership consumer capabilities differ from its channel matrix",
        );
    }
    let probe = broadcast(Rf {
        consumer: Consumer::ProbeKey,
        ..Rf::blocking()
    });
    invalid_site(
        &probe,
        false,
        |f| {
            f.consumers[0].endpoint.node = SCAN;
            f.equality_witnesses[0].join = SCAN;
        },
        "runtime-filter probe consumer outside a hash join",
    );
    invalid_site(
        &probe,
        false,
        |f| f.consumers[0].apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
        "runtime-filter probe consumer apply point differs from its probe input",
    );
    invalid_site(
        &probe,
        false,
        |f| {
            let RuntimeFilterDomain::Membership { ty, .. } = &mut f.domain else {
                unreachable!()
            };
            *ty = ValueType::new(DataType::Int32, false);
        },
        "runtime-filter probe key type differs from its membership type",
    );
    invalid_site(
        &probe,
        false,
        |f| {
            let RuntimeFilterDomain::Membership { null_semantics, .. } = &mut f.domain else {
                unreachable!()
            };
            *null_semantics = RuntimeFilterNullSemantics::NullSafeEqual;
        },
        "runtime-filter NULL semantics differ from the join probe equality",
    );
}

#[test]
fn ordered_contract_inconsistencies_keep_their_contract_classification() {
    let package = aggregate_topn();
    invalid_site(
        &package,
        true,
        |f| {
            f.domain = RuntimeFilterDomain::Membership {
                ty: int64(),
                null_semantics: RuntimeFilterNullSemantics::NeverMatches,
            }
        },
        "Aggregate TopN runtime filter requires an ordered domain",
    );
    invalid_site(
        &package,
        true,
        |f| f.lifecycle = RuntimeFilterLifecycle::CompleteOnce,
        "Aggregate TopN runtime filter requires monotonic tightening",
    );
    invalid_site(
        &package,
        true,
        |f| f.reduction = RuntimeFilterReduction::UnionOrderedHull,
        "Aggregate TopN runtime filter requires monotonic tightening",
    );
    invalid_site(
        &package,
        true,
        |f| {
            let RuntimeFilterProducerTarget::AggregateTopNKey { offset, .. } =
                &mut f.producers[0].target
            else {
                unreachable!()
            };
            *offset = 1;
        },
        "Aggregate TopN runtime-filter phase, limit or offset differs",
    );
    invalid_site(
        &package,
        true,
        |f| {
            let RuntimeFilterProducerTarget::AggregateTopNKey { limit, .. } =
                &mut f.producers[0].target
            else {
                unreachable!()
            };
            *limit = 0;
        },
        "Aggregate TopN runtime-filter limit is zero",
    );
    invalid_site(
        &package,
        false,
        |f| f.consumers[0].endpoint.node = AGGREGATE,
        "Aggregate TopN runtime-filter consumer requires a scan source",
    );
    invalid_site(
        &package,
        false,
        |f| f.consumers[0].capabilities = Box::from([RuntimeFilterArtifactCapability::EmptyDomain]),
        "Aggregate TopN runtime-filter consumer capabilities differ from its channel matrix",
    );
    for activation in [
        RuntimeFilterConsumerActivation::BlockingSnapshot,
        RuntimeFilterConsumerActivation::NonBlockingLive {
            late_apply: LateApplyGranularity::Row,
        },
    ] {
        invalid_site(
            &package,
            false,
            |f| f.consumers[0].activation = activation,
            "Aggregate TopN runtime-filter consumer requires live scan activation",
        );
    }
    for (change, feature) in [
        (0, "inclusive ordered runtime-filter domain"),
        (1, "Aggregate TopN runtime-filter positive u32 limit"),
        (2, "Aggregate TopN runtime-filter live Batch scan consumer"),
    ] {
        let error = raw_site_refusal(&package, change != 2, |f| match change {
            0 => {
                let RuntimeFilterDomain::Ordered { inclusive, .. } = &mut f.domain else {
                    unreachable!()
                };
                *inclusive = false;
            }
            1 => {
                let RuntimeFilterProducerTarget::AggregateTopNKey { limit, .. } =
                    &mut f.producers[0].target
                else {
                    unreachable!()
                };
                *limit = u64::from(u32::MAX) + 1;
            }
            _ => {
                f.consumers[0].activation = RuntimeFilterConsumerActivation::NonBlockingLive {
                    late_apply: LateApplyGranularity::RowGroup,
                }
            }
        });
        assert!(
            matches!(error, FragmentCompileError::Unsupported { feature: actual, .. } if actual == feature)
        );
    }
}

#[test]
fn legal_extra_membership_capabilities_stay_named_installation_refusals() {
    for (consumer, feature) in [
        (
            Consumer::BlockingScan,
            "runtime-filter consumer capabilities other than membership and empty domain",
        ),
        (
            Consumer::ProbeKey,
            "runtime-filter probe consumer capabilities other than membership and empty domain",
        ),
    ] {
        let package = broadcast(Rf {
            consumer,
            ..Rf::blocking()
        });
        let error = raw_site_refusal(&package, false, |filter| {
            filter.consumers[0].capabilities = Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::OrderedRange,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]);
        });
        assert!(
            matches!(error, FragmentCompileError::Unsupported { feature: actual, .. } if actual == feature)
        );
    }
}
