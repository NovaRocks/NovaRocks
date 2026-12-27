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

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::TupleDomain;
use novarocks_physical_plan::{ConnectorReadOccurrenceId, ValueType};
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::fixtures;

use super::*;

fn identity() -> TableIdentity {
    TableIdentity::new("iceberg", "db", "orders")
}

fn a_binding() -> novarocks_sql::binding::SqlTableBindingId {
    SqlTableBindingAllocator::try_new_for_test(std::num::NonZeroU64::new(1).unwrap())
        .expect("allocator")
        .allocate()
        .expect("binding")
}

#[test]
fn detail_qualifies_the_original_relation_name_once() {
    let data = ConnectorReadRelationNeed::Data {
        relation: identity(),
        version: ConnectorReadVersionNeed::Current,
    };
    let files = ConnectorReadRelationNeed::Metadata {
        relation: identity(),
        kind: MetadataTableKind::Files,
        version: ConnectorReadVersionNeed::Current,
    };
    assert_eq!(detail_relation_name(&data).unwrap(), "iceberg.db.orders");
    assert_eq!(
        detail_relation_name(&files).unwrap(),
        "iceberg.db.orders$files"
    );
}

#[test]
fn partitions_cannot_be_frozen_as_a_connector_metadata_relation() {
    assert!(
        metadata_kind(MetadataTableKind::Partitions)
            .unwrap_err()
            .to_string()
            .contains("invariant: $partitions is a SQL view over $files")
    );
    assert_eq!(
        metadata_kind(MetadataTableKind::Files).unwrap().as_str(),
        "$files"
    );
}

#[test]
fn single_metadata_unit_preserves_unconstrained_static_distribution() {
    let relation = ConnectorReadRelationNeed::Metadata {
        relation: identity(),
        kind: MetadataTableKind::Snapshots,
        version: ConnectorReadVersionNeed::Current,
    };
    let properties =
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, Vec::new())
            .unwrap();
    assert_eq!(
        placement_of(&relation, Some(RuntimeSplitPlacement::SingleUnit)),
        RuntimeSplitPlacement::SingleUnit
    );
    let frozen = read_properties(&properties, &BTreeMap::new(), "orders$snapshots").unwrap();
    assert!(matches!(
        frozen.distribution,
        ProjectedReadDistribution::Unconstrained
    ));
    assert!(frozen.ordering.is_empty());
    assert_eq!(
        placement_of(&relation, Some(RuntimeSplitPlacement::Spread)),
        RuntimeSplitPlacement::Spread
    );
    let spread = read_properties(&properties, &BTreeMap::new(), "orders$snapshots").unwrap();
    assert!(matches!(
        spread.distribution,
        ProjectedReadDistribution::Unconstrained
    ));
}

#[test]
fn ordering_uses_the_requested_price_ordinal_and_rejects_a_missing_projection() {
    use novarocks_connector_types::ConnectorReadOrderingKey;

    let (_, [id, price]) = read_settings::negotiation_handles();
    let properties = ConnectorReadProperties::try_new(
        ConnectorReadDistribution::Unconstrained,
        vec![ConnectorReadOrderingKey::new(
            price.clone(),
            ConnectorReadSortDirection::Descending,
            ConnectorReadNullOrdering::First,
        )],
    )
    .unwrap();
    let mut projected = BTreeMap::from([(id, 0), (price.clone(), 1)]);
    let frozen = read_properties(&properties, &projected, "orders").unwrap();
    let [key] = frozen.ordering.as_ref() else {
        panic!("one price ordering key")
    };
    assert_eq!(key.request_ordinal, 1);
    assert_eq!(key.direction, SortDirection::Descending);
    assert_eq!(key.null_ordering, NullOrdering::First);

    projected.remove(&price);
    assert!(matches!(read_properties(&properties, &projected, "orders"),
        Err(ConnectorReadError::Contract(detail)) if detail == "connector read of orders orders by a column it does not project"
    ));
}

/// One read of one column, with one predicate and a limit, so both
/// responsibilities below have something to be decided about.
fn a_need(limit: Option<u64>) -> ConnectorReadNeed {
    let column = fixtures::connector_read_column_need(
        0,
        "order_key",
        ValueType::new(arrow::datatypes::DataType::Int64, false),
        ConnectorValueType::BigInt,
    )
    .expect("column need");
    let predicate = fixtures::connector_read_predicate_need(
        fixtures::connector_predicate_occurrence(0),
        Constraint::of_summary(TupleDomain::all()),
    );
    fixtures::connector_read_need(
        1,
        ConnectorReadOccurrenceId::new(1),
        a_binding(),
        ConnectorReadRelationNeed::Data {
            relation: identity(),
            version: ConnectorReadVersionNeed::Current,
        },
        vec![column],
        vec![predicate],
        limit,
    )
    .expect("connector read need")
}

/// The offer layout production builds for this need: projection, then
/// filter, then limit. Only the positions matter to what is read back, so
/// the operations themselves stand in for ones carrying connector columns.
fn offer_of(need: &ConnectorReadNeed) -> OfferedOps {
    let mut ops = vec![ReadPushdownOp::Projection {
        assignments: Vec::new(),
    }];
    let filter = (!need.predicates().is_empty()).then(|| {
        ops.push(ReadPushdownOp::Filter {
            constraint: Constraint::of_summary(TupleDomain::all()),
        });
        ops.len() - 1
    });
    let limit = need.limit().map(|rows| {
        ops.push(ReadPushdownOp::Limit { rows });
        ops.len() - 1
    });
    OfferedOps {
        ops,
        filter,
        limit,
        relaxed: false,
    }
}

/// One answer per offered operation, in the offered order.
fn all_answered(
    offer: &OfferedOps,
    filter: ReadPushdownDisposition,
    limit: ReadPushdownDisposition,
) -> Vec<ReadPushdownOutcome> {
    let mut outcomes = vec![answered(ReadPushdownDisposition::Exact); offer.ops.len()];
    if let Some(index) = offer.filter {
        outcomes[index] = answered(filter);
    }
    if let Some(index) = offer.limit {
        outcomes[index] = answered(limit);
    }
    outcomes
}

fn answered(disposition: ReadPushdownDisposition) -> ReadPushdownOutcome {
    ReadPushdownOutcome {
        disposition,
        residual: None,
    }
}

/// The version a read names is the admitted input it reads, and it selects
/// that input by value alone.
#[test]
fn a_read_names_the_input_it_was_admitted_against() {
    assert!(matches!(
        frozen_input(&ConnectorReadRelationNeed::Data {
            relation: identity(),
            version: ConnectorReadVersionNeed::Current,
        }),
        Ok(QueryFrozenReadInput::Current)
    ));
    assert!(matches!(
        frozen_input(&ConnectorReadRelationNeed::FrozenInputSet {
            relation: identity(),
            version: ConnectorReadVersionNeed::Snapshot(7),
        }),
        Ok(QueryFrozenReadInput::Snapshot(7))
    ));
}

/// A change window uses the already admitted generation, while its exact
/// endpoints select the connector's window rather than the whole table.
#[test]
fn change_window_uses_the_admitted_generation() {
    let relation = ConnectorReadRelationNeed::Delta {
        relation: identity(),
        from_snapshot_id: 1,
        to_snapshot_id: 2,
    };
    assert!(matches!(
        frozen_input(&relation),
        Ok(QueryFrozenReadInput::Current)
    ));
}

/// A cohort names no version because the cohort is the read. Each names
/// its own admitted input, and the carrier admitted under it is what the
/// freeze opens.
#[test]
fn a_cohort_names_the_admitted_input_it_was_frozen_as() {
    assert!(matches!(
        frozen_input(&ConnectorReadRelationNeed::PinnedFileSet {
            relation: identity(),
        }),
        Ok(QueryFrozenReadInput::PinnedFileSet)
    ));
}

/// Only `Exact` relieves the engine. A connector that prunes has answered
/// about its own work, not about which rows the query returns, so the
/// engine keeps evaluating every predicate.
#[test]
fn only_an_exact_filter_answer_guarantees_a_predicate() {
    let need = a_need(None);
    let offer = offer_of(&need);
    for (disposition, expected) in [
        (ReadPushdownDisposition::Exact, ScanFilterDecision::Exact),
        (
            ReadPushdownDisposition::PruningOnly,
            ScanFilterDecision::PruningOnly,
        ),
        (
            ReadPushdownDisposition::Unsupported,
            ScanFilterDecision::PruningOnly,
        ),
    ] {
        let mut outcomes = all_answered(&offer, disposition, ReadPushdownDisposition::Exact);
        if disposition == ReadPushdownDisposition::Exact {
            let filter = &mut outcomes[offer.filter.unwrap()];
            filter.residual = Some(ConnectorReadConstraint::of_summary(TupleDomain::all()));
        }
        assert_eq!(filter_disposition(&offer, &outcomes), Some(disposition));
        let facts = predicate_facts(&need, &offer, &outcomes);
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].guarantee(), expected, "{disposition:?}");
    }

    let mut outcomes = all_answered(
        &offer,
        ReadPushdownDisposition::Exact,
        ReadPushdownDisposition::Exact,
    );
    outcomes[offer.filter.unwrap()].residual =
        Some(ConnectorReadConstraint::of_summary(TupleDomain::none()));
    assert_eq!(
        predicate_facts(&need, &offer, &outcomes)[0].guarantee(),
        ScanFilterDecision::PruningOnly
    );
}

/// A filter the connector declined leaves the reader nothing to apply. The
/// engine evaluates the whole predicate regardless of unit placement.
#[test]
fn a_declined_filter_leaves_the_reader_nothing() {
    let need = a_need(None);
    let mut offer = offer_of(&need);
    // A non-trivial summary distinguishes a declined Filter from one the
    // reader actually receives for pruning.
    offer.ops[offer.filter.unwrap()] = ReadPushdownOp::Filter {
        constraint: ConnectorReadConstraint::of_summary(TupleDomain::none()),
    };
    let pruning = all_answered(
        &offer,
        ReadPushdownDisposition::PruningOnly,
        ReadPushdownDisposition::Exact,
    );
    let (enforced, unenforced, remaining) = filter_responsibility(&offer, &pruning, false);
    assert!(enforced.is_all());
    assert!(unenforced.is_none());
    assert!(remaining.is_none());
    for disposition in [
        ReadPushdownDisposition::Unsupported,
        // `Exact` without a residual is the same case: a connector that
        // guarantees a filter says what remains, and without that we
        // cannot tell what it kept.
        ReadPushdownDisposition::Exact,
    ] {
        let outcomes = all_answered(&offer, disposition, ReadPushdownDisposition::Exact);
        assert_eq!(filter_disposition(&offer, &outcomes), Some(disposition));
        let (enforced, unenforced, remaining) = filter_responsibility(&offer, &outcomes, false);
        assert!(!entire_filter_exact(&need, &offer, &outcomes));
        assert_eq!(enforced, TupleDomain::all(), "{disposition:?}");
        assert_eq!(unenforced, TupleDomain::all(), "{disposition:?}");
        assert!(remaining.is_none(), "{disposition:?}");
    }
}

/// A limit the connector only used stays the engine's to enforce; repeating
/// a limit is free, and not repeating one the connector never guaranteed
/// returns rows the query excluded.
#[test]
fn a_limit_is_residual_unless_the_connector_took_it_on() {
    let unasked = a_need(None);
    assert!(matches!(
        limit_fact(&unasked, &offer_of(&unasked), &[]),
        ConnectorReadLimitFact::NotRequested
    ));
    let need = a_need(Some(10));
    let offer = offer_of(&need);
    let took_it_on = all_answered(
        &offer,
        ReadPushdownDisposition::Exact,
        ReadPushdownDisposition::Exact,
    );
    assert!(matches!(
        limit_fact(&need, &offer, &took_it_on),
        ConnectorReadLimitFact::Exact(10)
    ));
    let only_used_it = all_answered(
        &offer,
        ReadPushdownDisposition::Exact,
        ReadPushdownDisposition::PruningOnly,
    );
    assert!(matches!(
        limit_fact(&need, &offer, &only_used_it),
        ConnectorReadLimitFact::Residual(10)
    ));
}

mod read_settings;

mod domain_selection;
