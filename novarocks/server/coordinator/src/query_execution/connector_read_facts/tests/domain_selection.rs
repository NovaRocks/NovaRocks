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

// Inspect private offers before the sole freeze, including original SQL ownership.
use super::*;
use novarocks_connector_types::{Bound, ConnectorValue};
use novarocks_proto::physical_package_v2::{
    ScanColumnDomain, ScanColumnDomains, ScanTupleDomain, scan_tuple_domain,
};
use novarocks_rpc_codec::TransportMessageLimits;
use novarocks_rpc_codec::connector_read::{domain_encode_resource_facts, encode_domain};
use novarocks_sql::compiler::SqlCompileControl;
use prost::Message;

fn points(ty: ConnectorValueType, values: Vec<ConnectorValue>, negated: bool) -> Domain {
    let set = if negated {
        let mut low = Bound::Unbounded;
        let mut ranges = Vec::new();
        for value in values {
            let high = Bound::Exclusive(value);
            ranges.push(Range::try_new(ty, low, high.clone()).unwrap());
            low = high;
        }
        ranges.push(Range::try_new(ty, low, Bound::Unbounded).unwrap());
        ValueSet::of_ranges(ty, ranges).unwrap()
    } else {
        ValueSet::of_values(ty, values).unwrap()
    };
    Domain::new(set, false)
}

#[test]
fn in_and_not_in_covers_leave_the_sql_filter_before_limit() {
    for negated in [false, true] {
        let set = [2, 7, 8, 10];
        let original = points(
            ConnectorValueType::Integer,
            set.into_iter().map(ConnectorValue::Integer).collect(),
            negated,
        );
        let cover = covering_domain(&original).unwrap().unwrap();
        assert!(!cover.null_allowed());
        assert_eq!(
            domain_encode_resource_facts(&original)
                .unwrap()
                .scalar_bytes,
            0
        );
        if negated {
            assert!(cover.values().is_all());
        } else {
            assert_eq!(
                cover.values().ranges(),
                &[Range::try_new(
                    ConnectorValueType::Integer,
                    Bound::Inclusive(ConnectorValue::Integer(2)),
                    Bound::Inclusive(ConnectorValue::Integer(10))
                )
                .unwrap()]
            );
        }
        let rows = [None, Some(3), Some(2), Some(2), Some(4), Some(8), Some(10)];
        let expected = rows
            .into_iter()
            .flatten()
            .filter(|id| set.contains(id) != negated)
            .take(2)
            .collect::<Vec<_>>();
        let selected = rows
            .into_iter()
            .flatten()
            .filter(|id| {
                let value = ConnectorValue::Integer(*id);
                cover.values().contains_value(&value).unwrap()
                    && original.values().contains_value(&value).unwrap()
            })
            .take(2)
            .collect::<Vec<_>>();
        assert_eq!(selected, expected);
    }
    assert!(
        covering_domain(&Domain::none(ConnectorValueType::Integer))
            .unwrap()
            .is_none()
    );
}

fn text_inputs(
    domain: Domain,
) -> (
    ConnectorReadNeed,
    Vec<ConnectorReadAssignment>,
    ConnectorReadTableHandle,
) {
    let (table, [first, second]) = read_settings::negotiation_handles();
    let names = ["a", "b", "alias"];
    let columns = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            fixtures::connector_read_column_need(
                i as u32,
                name,
                ValueType::new(arrow::datatypes::DataType::Utf8, false),
                ConnectorValueType::Varchar,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let assignments = names
        .into_iter()
        .zip([first.clone(), second, first])
        .map(|(name, column)| {
            ConnectorReadAssignment::try_new(name, column, ConnectorValueType::Varchar).unwrap()
        })
        .collect();
    let other = Domain::single_value(ConnectorValue::Varchar(Arc::from("keep"))).unwrap();
    let predicates = [(0, domain), (1, other)]
        .into_iter()
        .map(|(id, domain)| {
            fixtures::connector_read_predicate_need(
                fixtures::connector_predicate_occurrence(id),
                Constraint::of_summary(
                    TupleDomain::with_column_domains(BTreeMap::from([(id, domain)])).unwrap(),
                ),
            )
        })
        .collect::<Vec<_>>();
    let need = fixtures::connector_read_need(
        1,
        ConnectorReadOccurrenceId::new(1),
        a_binding(),
        ConnectorReadRelationNeed::Data {
            relation: identity(),
            version: ConnectorReadVersionNeed::Current,
        },
        columns,
        predicates,
        Some(2),
    )
    .unwrap();
    (need, assignments, table)
}

fn exact_answer(operation: &ReadNegotiation) -> ReadNegotiated {
    ReadNegotiated {
        handle: operation.handle.clone(),
        changed: true,
        outcomes: operation
            .ops
            .iter()
            .map(|op| ReadPushdownOutcome {
                disposition: ReadPushdownDisposition::Exact,
                residual: matches!(op, ReadPushdownOp::Filter { .. })
                    .then(|| Constraint::of_summary(TupleDomain::all())),
            })
            .collect(),
    }
}

fn operation_limit(request_bytes: usize) -> usize {
    crate::query_execution::completion_facts::read_apply_operations_bytes(
        TransportMessageLimits {
            ordinary_request_max_bytes: request_bytes,
            ..TransportMessageLimits::DEFAULT
        }
        .validate()
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn actual_endpoint_bytes_price_each_accepted_column_once_and_select_only_before_freeze() {
    const WIDTH: usize = 60 * 1024;
    for negated in [false, true] {
        let values = (0..600)
            .map(|i| ConnectorValue::Varchar(Arc::from(format!("{i:0WIDTH$}"))))
            .collect();
        let domain = points(ConnectorValueType::Varchar, values, negated);
        let facts = domain_encode_resource_facts(&domain).unwrap();
        assert_eq!(facts.scalar_bytes, 1200 * WIDTH);
        assert_eq!(facts.range_count, if negated { 601 } else { 600 });
        let (need, assignments, table) = text_inputs(domain);
        let offer = || offered_ops(&need, &assignments, &column_ordinals(&assignments)).unwrap();
        let scalar_bytes = facts.scalar_bytes + 2 * "keep".len();
        let original = offered_constraint(&offer());
        let tuple = ScanTupleDomain {
            kind: Some(scan_tuple_domain::Kind::Columns(ScanColumnDomains {
                entries: assignments[..2]
                    .iter()
                    .enumerate()
                    .map(|(ordinal, assignment)| ScanColumnDomain {
                        column_ordinal: ordinal as u32,
                        domain: Some(encode_domain(
                            original.summary().domain_for(assignment.column()).unwrap(),
                        )),
                    })
                    .collect(),
            })),
        };
        // Even this inner protobuf is larger than the scalar floor. No retry
        // or loss of pruning is warranted when only the full request is too big.
        assert!(tuple.encoded_len() > scalar_bytes);
        drop(tuple);
        let control = SqlCompileControl::unbounded();
        let default = operation_limit(64 * 1024 * 1024);
        let expanded = operation_limit(80 * 1024 * 1024);
        for (limit, relaxed) in [
            (expanded, false),
            (scalar_bytes, false),
            (scalar_bytes - 1, true),
            (default, true),
        ] {
            let mut calls = 0;
            let (selected, answer) = select_read_offer(&need, offer(), &table, limit, &control, |op| {
                calls += 1;
                assert!(matches!(op.ops.first(), Some(ReadPushdownOp::Projection { assignments }) if assignments.len() == 3));
                assert_eq!(matches!(op.ops.last(), Some(ReadPushdownOp::Limit { .. })), calls==1);
                Ok(exact_answer(op))
            }).unwrap();
            assert_eq!(calls, if relaxed { 2 } else { 1 });
            assert_eq!(
                entire_filter_exact(&need, &selected, &answer.outcomes),
                !relaxed
            );
            let guaranteed = if relaxed {
                PredicateGuaranteeKind::PruningOnly
            } else {
                PredicateGuaranteeKind::Exact
            };
            assert!(
                predicate_facts(&need, &selected, &answer.outcomes)
                    .iter()
                    .all(|fact| fact.guarantee() == guaranteed)
            );
            assert_eq!(
                limit_fact(&need, &selected, &answer.outcomes),
                if relaxed {
                    ConnectorReadLimitFact::Residual(2)
                } else {
                    ConnectorReadLimitFact::Exact(2)
                }
            );
            let selected = offered_constraint(&selected);
            assert_eq!(
                selected.summary().domain_for(assignments[1].column()),
                original.summary().domain_for(assignments[1].column())
            );
            let first = selected
                .summary()
                .domain_for(assignments[0].column())
                .unwrap();
            if relaxed {
                assert_eq!(first.values().ranges().len(), 1);
                assert_eq!(first.values().is_all(), negated);
                assert!(!first.null_allowed());
            } else {
                assert_eq!(selected, original);
            }
        }
        let (declined, _) = select_read_offer(&need, offer(), &table, default, &control, |op| {
            Ok(ReadNegotiated::unchanged(op.handle.clone(), op.ops.len()))
        })
        .unwrap();
        assert!(!declined.relaxed);
    }
}

#[test]
fn only_a_still_oversized_cover_is_omitted_and_failures_never_request_another_offer() {
    let domain = points(
        ConnectorValueType::Varchar,
        ["a", "b", "c"]
            .map(|prefix| ConnectorValue::Varchar(Arc::from(prefix.repeat(4096))))
            .to_vec(),
        false,
    );
    let (need, assignments, table) = text_inputs(domain);
    let original = || offered_ops(&need, &assignments, &column_ordinals(&assignments)).unwrap();
    let control = SqlCompileControl::unbounded();
    let mut attempts = Vec::new();
    let (chosen, answer) = select_read_offer(&need, original(), &table, 4096, &control, |op| {
        let ReadPushdownOp::Filter { constraint } = &op.ops[1] else {
            panic!("lost second column")
        };
        attempts.push(
            constraint
                .summary()
                .domain_for(assignments[0].column())
                .map(|d| d.values().ranges().len()),
        );
        assert!(
            constraint
                .summary()
                .domain_for(assignments[1].column())
                .is_some()
        );
        Ok(exact_answer(op))
    })
    .unwrap();
    assert_eq!(attempts, [Some(3), Some(1), None]);
    assert!(!entire_filter_exact(&need, &chosen, &answer.outcomes));
    let mut calls = 0;
    let error = select_read_offer(&need, original(), &table, 4096, &control, |op| {
        calls += 1;
        if calls == 2 {
            return Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "negotiation refused",
            ));
        }
        Ok(exact_answer(op))
    });
    assert!(
        matches!(error, Err(ConnectorReadError::Connector { error, .. }) if error.kind() == novarocks_connector_types::ConnectorErrorKind::ResourceExhausted)
    );
    assert_eq!(calls, 2);
}
