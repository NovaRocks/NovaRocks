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

//! Inspect optimizer distribution and ordering requirements.

use super::*;

#[test]
fn variant_group_placement_answers_only_the_same_complete_group_key() {
    let keys = [ColumnId(1), ColumnId(2)];
    let placed = DistributionSpec::hash_partitioned(keys, HashSource::VariantGrouping);
    assert!(placed.satisfies(&placed));
    assert!(!placed.satisfies(&DistributionSpec::hash_partitioned(
        [keys[0], keys[1], ColumnId(3)],
        HashSource::VariantGrouping,
    )));
    assert!(!placed.satisfies(&DistributionSpec::hash_partitioned(
        keys,
        HashSource::VariantJoin
    )));
    assert!(!placed.satisfies(&DistributionSpec::shuffle_agg(keys)));
    assert!(!DistributionSpec::hash_partitioned(keys, HashSource::VariantJoin).satisfies(&placed));
}

#[test]
fn shuffle_agg_subset_satisfies_finer_shuffle_agg_requirement() {
    let provided = DistributionSpec::shuffle_agg([ColumnId(1)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2)]);
    assert!(provided.satisfies(&required));
}

#[test]
fn shuffle_agg_superset_does_not_satisfy_coarser_shuffle_agg_requirement() {
    let provided = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(1)]);
    assert!(!provided.satisfies(&required));
}

#[test]
fn shuffle_join_requires_exact_ordered_keys() {
    let provided = DistributionSpec::shuffle_join([ColumnId(1), ColumnId(2)]);
    let exact = DistributionSpec::shuffle_join([ColumnId(1), ColumnId(2)]);
    let reordered = DistributionSpec::shuffle_join([ColumnId(2), ColumnId(1)]);
    let prefix = DistributionSpec::shuffle_join([ColumnId(1)]);

    assert!(provided.satisfies(&exact));
    assert!(!provided.satisfies(&reordered));
    assert!(!provided.satisfies(&prefix));
}

#[test]
fn shuffle_join_does_not_satisfy_narrower_shuffle_agg_requirement() {
    let provided = DistributionSpec::shuffle_join([ColumnId(10), ColumnId(20)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(10)]);
    assert!(!provided.satisfies(&required));
}

#[test]
fn cross_source_rules_are_conservative() {
    let agg_exact = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2)]);
    let join_exact = DistributionSpec::shuffle_join([ColumnId(1), ColumnId(2)]);
    let join_finer = DistributionSpec::shuffle_join([ColumnId(1)]);
    let agg_finer_required = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2), ColumnId(3)]);

    assert!(agg_exact.satisfies(&join_exact));
    assert!(join_finer.satisfies(&agg_finer_required));
    assert!(!join_exact.satisfies(&DistributionSpec::shuffle_agg([ColumnId(1)])));
}

#[test]
fn canonical_map_distribution_cannot_reuse_a_legacy_partition() {
    let keys = [ColumnId(1), ColumnId(2)];
    let legacy_set = DistributionSpec::shuffle_join(keys);
    let map_set = DistributionSpec::hash_partitioned(keys, HashSource::MapSet);
    let map_group = DistributionSpec::hash_partitioned(keys, HashSource::MapGrouping);
    let coarser = DistributionSpec::hash_partitioned([ColumnId(1)], HashSource::MapGrouping);

    assert!(!legacy_set.satisfies(&map_set));
    assert!(!map_group.satisfies(&legacy_set));
    assert!(map_set.satisfies(&map_group));
    assert!(coarser.satisfies(&map_group));
    assert!(!coarser.satisfies(&map_set));
}

#[test]
fn hash_constructors_drop_unset_and_dedup_preserving_first_seen_order() {
    let spec = DistributionSpec::shuffle_agg([
        ColumnId(3),
        ColumnId::UNSET,
        ColumnId(1),
        ColumnId(3),
        ColumnId(2),
    ]);

    assert_eq!(spec.hash_source(), Some(HashSource::ShuffleAgg));
    assert_eq!(
        spec.hash_cols(),
        Some([ColumnId(3), ColumnId(1), ColumnId(2)].as_slice())
    );
    match spec {
        DistributionSpec::HashPartitioned { cols, source } => {
            assert_eq!(source, HashSource::ShuffleAgg);
            assert_eq!(cols, vec![ColumnId(3), ColumnId(1), ColumnId(2)]);
        }
        other => panic!("expected hash distribution, got {other:?}"),
    }
}

#[test]
fn hash_partitioned_satisfies_exact_match() {
    let provided = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2)]);
    assert!(provided.satisfies(&required));
}

#[test]
fn shuffle_agg_does_not_satisfy_disjoint_columns() {
    let provided = DistributionSpec::shuffle_agg([ColumnId(1)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(2)]);
    assert!(!provided.satisfies(&required));
}

#[test]
fn shuffle_agg_subset_match_ignores_order() {
    // Order within the hash key vector doesn't matter — what matters
    // is that the required column is part of the hash.
    let provided = DistributionSpec::shuffle_agg([ColumnId(2)]);
    let required = DistributionSpec::shuffle_agg([ColumnId(1), ColumnId(2), ColumnId(3)]);
    assert!(provided.satisfies(&required));
}

#[test]
fn shuffle_join_does_not_satisfy_when_required_has_extra() {
    let provided = DistributionSpec::shuffle_join([ColumnId(1)]);
    let required = DistributionSpec::shuffle_join([ColumnId(1), ColumnId(2)]);
    assert!(!provided.satisfies(&required));
}

#[test]
fn gather_does_not_satisfy_hash_partitioned() {
    let provided = DistributionSpec::Gather;
    let required = DistributionSpec::shuffle_agg([ColumnId(1)]);
    assert!(!provided.satisfies(&required));
}

#[test]
fn broadcast_distribution_satisfies_only_broadcast_and_any() {
    let provided = DistributionSpec::Broadcast;

    assert!(provided.satisfies(&DistributionSpec::Any));
    assert!(provided.satisfies(&DistributionSpec::Broadcast));
    assert!(!provided.satisfies(&DistributionSpec::Gather));
    assert!(!provided.satisfies(&DistributionSpec::shuffle_join([ColumnId(1)])));
    assert!(!DistributionSpec::Gather.satisfies(&DistributionSpec::Broadcast));
    assert!(!DistributionSpec::shuffle_join([ColumnId(1)]).satisfies(&DistributionSpec::Broadcast));
}

#[test]
fn physical_property_set_broadcast_uses_any_ordering() {
    let props = PhysicalPropertySet::broadcast();
    assert_eq!(props.distribution, DistributionSpec::Broadcast);
    assert_eq!(props.ordering, OrderingSpec::Any);
}

#[test]
fn ordering_from_sort_keys_returns_any_for_empty_keys() {
    assert_eq!(OrderingSpec::from_sort_keys([]), OrderingSpec::Any);
}

#[test]
fn ordering_from_sort_keys_preserves_keys() {
    let required = OrderingSpec::from_sort_keys([SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: true,
    }]);

    assert_eq!(
        required,
        OrderingSpec::Required(vec![SortKey {
            column: ColumnId(1),
            asc: true,
            nulls_first: true,
        }])
    );
}

#[test]
fn any_required_is_satisfied_by_anything() {
    for provided in [
        DistributionSpec::Any,
        DistributionSpec::Gather,
        DistributionSpec::shuffle_agg([ColumnId(1)]),
    ] {
        assert!(provided.satisfies(&DistributionSpec::Any));
    }
}

#[test]
fn ordering_prefix_satisfies_shorter_required_ordering() {
    let provided = OrderingSpec::Required(vec![
        SortKey {
            column: ColumnId(1),
            asc: true,
            nulls_first: true,
        },
        SortKey {
            column: ColumnId(2),
            asc: false,
            nulls_first: false,
        },
    ]);
    let required = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: true,
    }]);

    assert!(provided.satisfies(&required));
}

#[test]
fn ordering_rejects_direction_or_nulls_mismatch() {
    let provided = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: true,
    }]);
    let desc_required = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(1),
        asc: false,
        nulls_first: true,
    }]);
    let nulls_last_required = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: false,
    }]);

    assert!(!provided.satisfies(&desc_required));
    assert!(!provided.satisfies(&nulls_last_required));
}

#[test]
fn ordering_prefix_stays_strict_without_equivalence_helper() {
    let provided = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(1),
        asc: true,
        nulls_first: false,
    }]);
    let required = OrderingSpec::Required(vec![SortKey {
        column: ColumnId(2),
        asc: true,
        nulls_first: false,
    }]);

    assert!(!provided.satisfies(&required));
}

#[test]
fn column_id_set_sorts_dedups_and_drops_unset() {
    let set = ColumnIdSet::from_columns([
        ColumnId(3),
        ColumnId::UNSET,
        ColumnId(1),
        ColumnId(3),
        ColumnId(2),
    ]);
    assert_eq!(
        set.iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2), ColumnId(3)]
    );
    assert!(set.contains(ColumnId(2)));
    assert!(!set.contains(ColumnId::UNSET));
}

#[test]
fn column_id_set_union_keeps_stable_order() {
    let left = ColumnIdSet::from_columns([ColumnId(3), ColumnId(1)]);
    let right = ColumnIdSet::from_columns([ColumnId(2), ColumnId(3)]);
    assert_eq!(
        left.union(&right).iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2), ColumnId(3)]
    );
}

#[test]
fn equivalence_classes_merge_transitively() {
    let mut classes = EquivalenceClasses::default();
    classes.merge_pair(ColumnId(1), ColumnId(2));
    classes.merge_pair(ColumnId(2), ColumnId(3));
    let class = classes.class_containing(ColumnId(1)).expect("class for c1");
    assert_eq!(
        class.iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2), ColumnId(3)]
    );
    assert_eq!(classes.classes().len(), 1);
}

#[test]
fn equivalence_classes_extend_merges_overlapping_classes() {
    let mut left = EquivalenceClasses::default();
    left.merge_pair(ColumnId(1), ColumnId(2));
    let mut right = EquivalenceClasses::default();
    right.merge_pair(ColumnId(2), ColumnId(4));
    left.extend_from(&right);
    let class = left.class_containing(ColumnId(4)).expect("class for c4");
    assert_eq!(
        class.iter().collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2), ColumnId(4)]
    );
}

#[test]
fn ordinary_set_requests_require_exact_exchange_v1_positions() {
    use HashSource::*;
    let keys = [ColumnId(1), ColumnId(2)];
    let set = DistributionSpec::hash_partitioned(keys, ShuffleSet);
    for source in [
        ShuffleAgg,
        ShuffleJoin,
        ShuffleSet,
        MapGrouping,
        MapSet,
        VariantJoin,
        VariantGrouping,
    ] {
        let compatible = matches!(source, ShuffleAgg | ShuffleJoin | ShuffleSet);
        let same = DistributionSpec::hash_partitioned(keys, source);
        assert_eq!(same.satisfies(&set), compatible);
        assert_eq!(set.satisfies(&same), compatible);
        assert!(!DistributionSpec::hash_partitioned([keys[1], keys[0]], source).satisfies(&set));
        assert!(!DistributionSpec::hash_partitioned([keys[0]], source).satisfies(&set));
    }
}
