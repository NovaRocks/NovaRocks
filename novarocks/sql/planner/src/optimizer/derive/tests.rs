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

//! Check which enforcers the optimizer requests for unmet properties.

use super::*;
use crate::column_id::ColumnId;

#[test]
fn needed_enforcers_distribution_mismatch() {
    let required = PhysicalPropertySet::gather();
    let provided = PhysicalPropertySet::any();
    let enforcers = needed_enforcers(&required, &provided, None, true);
    assert_eq!(enforcers.len(), 1);
    assert!(matches!(
        enforcers[0],
        EnforcerKind::Distribution(DistributionSpec::Gather)
    ));
}

#[test]
fn needed_enforcers_no_mismatch() {
    let required = PhysicalPropertySet::any();
    let provided = PhysicalPropertySet::gather();
    let enforcers = needed_enforcers(&required, &provided, None, true);
    assert!(enforcers.is_empty());
}

#[test]
fn default_required_alternative_wraps_legacy_deriver() {
    let scalars = ScalarArena::new();
    let op = Operator::PhysicalLimit(LimitOp {
        requires_order: false,
        limit: Some(10),
        offset: None,
        with_ties: false,
    });
    let parent = PhysicalPropertySet::gather();

    let legacy = derive_required(&op, &scalars, &parent, 1);
    let alternatives = derive_required_alternatives(&op, &scalars, &parent, 1);

    assert_eq!(alternatives.len(), 1);
    assert_eq!(alternatives[0].kind, PropertyAlternativeKind::Default);
    assert_eq!(alternatives[0].child_props, legacy);
}

#[test]
fn distribution_enforcer_cost_includes_startup_overhead() {
    let stats = Statistics {
        output_row_count: 1.0,
        column_statistics: Default::default(),
        ..Default::default()
    };

    let cost = estimate_enforcer_cost(
        &EnforcerKind::Distribution(DistributionSpec::Broadcast),
        &stats,
    );

    assert!(
        cost > CostOptions::default().exchange_startup_cost * CostOptions::default().cpu_weight,
        "distribution enforcers must model startup overhead for tiny exchanges"
    );
}

#[test]
fn distribution_enforcer_cost_estimate_has_network_dimension() {
    let stats = Statistics {
        output_row_count: 1000.0,
        column_statistics: Default::default(),
        ..Default::default()
    };
    let estimate = estimate_enforcer_cost_estimate(
        &EnforcerKind::Distribution(DistributionSpec::Gather),
        &DistributionSpec::Gather,
        &stats,
        &crate::optimizer::cost::CostOptions::default(),
    );

    assert!(estimate.memory_cost > 0.0);
    assert!(estimate.network_cost > 0.0);
}

#[test]
fn sort_enforcer_cost_estimate_saturates_huge_and_sanitizes_invalid_stats() {
    let options = crate::optimizer::cost::CostOptions::default();
    let huge_stats = Statistics {
        output_row_count: f64::MAX,
        column_statistics: Default::default(),
        ..Default::default()
    };
    let huge_estimate = estimate_enforcer_cost_estimate(
        &EnforcerKind::Sort(OrderingSpec::Any),
        &DistributionSpec::Gather,
        &huge_stats,
        &options,
    );

    assert!(huge_estimate.cpu_cost.is_finite());
    assert!(huge_estimate.cpu_cost > 1.0e299);
    assert!(huge_estimate.memory_cost.is_finite());
    assert!(huge_estimate.memory_cost > 1.0e299);
    assert_eq!(huge_estimate.network_cost, 0.0);

    let invalid_stats = Statistics {
        output_row_count: f64::NAN,
        column_statistics: Default::default(),
        ..Default::default()
    };
    let invalid_estimate = estimate_enforcer_cost_estimate(
        &EnforcerKind::Sort(OrderingSpec::Any),
        &DistributionSpec::Gather,
        &invalid_stats,
        &options,
    );

    assert!(invalid_estimate.cpu_cost.is_finite());
    assert!(invalid_estimate.cpu_cost >= 0.0);
    assert!(invalid_estimate.memory_cost.is_finite());
    assert!(invalid_estimate.memory_cost >= 0.0);
    assert_eq!(invalid_estimate.network_cost, 0.0);
}

#[test]
fn shuffle_join_output_needs_enforcer_for_narrower_shuffle_agg_requirement() {
    let required = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let provided = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10), ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };

    let enforcers = needed_enforcers(&required, &provided, None, true);
    assert_eq!(enforcers.len(), 1);
    match &enforcers[0] {
        EnforcerKind::Distribution(DistributionSpec::HashPartitioned { cols, source }) => {
            assert_eq!(*source, HashSource::ShuffleAgg);
            assert_eq!(cols.as_slice(), &[ColumnId(10)]);
        }
        other => panic!("expected ShuffleAgg([c10]) distribution enforcer, got {other:?}"),
    }
}

#[test]
fn exchanging_an_ordered_input_requires_sorting_again() {
    let ordering = OrderingSpec::Required(vec![crate::optimizer::property::SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: false,
    }]);
    let provided = PhysicalPropertySet {
        distribution: DistributionSpec::Any,
        ordering: ordering.clone(),
    };
    let required = PhysicalPropertySet {
        distribution: DistributionSpec::Gather,
        ordering,
    };
    assert!(matches!(
        needed_enforcers(&required, &provided, None, false).as_slice(),
        [
            EnforcerKind::Distribution(DistributionSpec::Gather),
            EnforcerKind::Sort(_)
        ]
    ));
    // Every producer sorts below the gather that merges them.
    let steps = needed_enforcers(&required, &provided, None, true);
    assert!(matches!(steps.as_slice(), [EnforcerKind::Sort(_)]));
    assert_eq!(enforcer_output(&steps[0], &provided), required);
}

#[test]
fn a_global_sort_does_not_read_a_broadcast_copy_directly() {
    let required = PhysicalPropertySet {
        distribution: DistributionSpec::Gather,
        ordering: ordered(&[1]),
    };
    assert!(matches!(
        needed_enforcers(&required, &PhysicalPropertySet::broadcast(), None, true).as_slice(),
        [
            EnforcerKind::Distribution(DistributionSpec::Gather),
            EnforcerKind::Sort(_)
        ]
    ));
}

#[test]
fn one_ordered_stream_serves_every_prefix_of_its_order() {
    let provided = PhysicalPropertySet {
        distribution: DistributionSpec::Gather,
        ordering: ordered(&[1, 2]),
    };
    for (columns, steps) in [
        (vec![1], 0),
        (vec![1, 2], 0),
        (vec![2], 1),
        (vec![1, 2, 3], 1),
    ] {
        let required = PhysicalPropertySet {
            distribution: DistributionSpec::Gather,
            ordering: ordered(&columns),
        };
        for distributed in [false, true] {
            assert_eq!(
                needed_enforcers(&required, &provided, None, distributed).len(),
                steps,
                "{columns:?}"
            );
        }
    }
}

#[test]
fn a_global_sort_pays_for_one_gather_unless_the_rows_are_together() {
    let options = CostOptions::default();
    let stats = Statistics {
        output_row_count: 1000.0,
        ..Default::default()
    };
    let sort = EnforcerKind::Sort(ordered(&[1]));
    let network = |input: DistributionSpec| {
        estimate_enforcer_cost_estimate(&sort, &input, &stats, &options).network_cost
    };
    let gather = estimate_enforcer_cost_estimate(
        &EnforcerKind::Distribution(DistributionSpec::Gather),
        &DistributionSpec::Any,
        &stats,
        &options,
    );
    assert_eq!(network(DistributionSpec::Gather), 0.0);
    assert_eq!(network(DistributionSpec::Any), gather.network_cost);
}

fn ordered(columns: &[u32]) -> OrderingSpec {
    OrderingSpec::Required(
        columns
            .iter()
            .map(|column| crate::optimizer::property::SortKey {
                column: ColumnId(*column),
                asc: true,
                nulls_first: false,
            })
            .collect(),
    )
}
