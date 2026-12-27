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

use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorPredicateDisposition, ConnectorPredicateDispositionKind,
    ConnectorScalarType, ConnectorScalarValue, ConnectorStaticComparisonOp,
    ConnectorStaticPredicate, ConnectorStaticPredicateColumn, ConnectorStaticPredicateId,
    ConnectorStaticPredicateKind, normalize_predicate_dispositions,
};

fn equal_to_seven(id: u32) -> ConnectorStaticPredicate {
    ConnectorStaticPredicate {
        id: ConnectorStaticPredicateId(id),
        column: ConnectorStaticPredicateColumn {
            field_ordinal: 0,
            data_type: ConnectorScalarType::Int32,
            nullable: false,
        },
        kind: ConnectorStaticPredicateKind::Comparison {
            op: ConnectorStaticComparisonOp::Eq,
            literal: ConnectorScalarValue::Int32(7),
        },
    }
}

#[test]
fn dispositions_are_normalized_to_predicate_order() {
    let predicates = vec![equal_to_seven(4), equal_to_seven(9)];
    let actual = normalize_predicate_dispositions(
        &predicates,
        &[
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(9),
                kind: ConnectorPredicateDispositionKind::Unsupported,
            },
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(4),
                kind: ConnectorPredicateDispositionKind::PruningOnly,
            },
        ],
    )
    .expect("valid response");
    assert_eq!(actual[0].predicate_id, ConnectorStaticPredicateId(4));
    assert_eq!(
        actual[0].kind,
        ConnectorPredicateDispositionKind::PruningOnly
    );
    assert_eq!(actual[1].predicate_id, ConnectorStaticPredicateId(9));
    assert_eq!(
        actual[1].kind,
        ConnectorPredicateDispositionKind::Unsupported
    );
}

#[test]
fn malformed_disposition_response_is_corrupt_data() {
    let predicates = vec![equal_to_seven(4)];
    let error = normalize_predicate_dispositions(&predicates, &[]).expect_err("missing ID");
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
}

fn at_least_forty_two(id: u32) -> ConnectorStaticPredicate {
    ConnectorStaticPredicate {
        id: ConnectorStaticPredicateId(id),
        column: ConnectorStaticPredicateColumn {
            field_ordinal: 2,
            data_type: ConnectorScalarType::Int32,
            nullable: false,
        },
        kind: ConnectorStaticPredicateKind::Comparison {
            op: ConnectorStaticComparisonOp::Ge,
            literal: ConnectorScalarValue::Int32(42),
        },
    }
}

#[test]
fn static_predicate_conformance_normalizes_a_total_out_of_order_response() {
    let predicates = vec![at_least_forty_two(4), at_least_forty_two(8)];
    let normalized = normalize_predicate_dispositions(
        &predicates,
        &[
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(8),
                kind: ConnectorPredicateDispositionKind::Unsupported,
            },
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(4),
                kind: ConnectorPredicateDispositionKind::Exact,
            },
        ],
    )
    .expect("total response is valid");

    assert_eq!(normalized[0].predicate_id, ConnectorStaticPredicateId(4));
    assert_eq!(normalized[0].kind, ConnectorPredicateDispositionKind::Exact);
    assert_eq!(normalized[1].predicate_id, ConnectorStaticPredicateId(8));
    assert_eq!(
        normalized[1].kind,
        ConnectorPredicateDispositionKind::Unsupported
    );
}

#[test]
fn static_predicate_conformance_rejects_unknown_or_duplicate_response_ids() {
    let predicates = vec![at_least_forty_two(4), at_least_forty_two(8)];
    let unknown = normalize_predicate_dispositions(
        &predicates,
        &[
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(4),
                kind: ConnectorPredicateDispositionKind::Unsupported,
            },
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(9),
                kind: ConnectorPredicateDispositionKind::Unsupported,
            },
        ],
    )
    .expect_err("unknown ID is malformed connector output");
    assert_eq!(unknown.kind(), ConnectorErrorKind::CorruptData);

    let duplicate = normalize_predicate_dispositions(
        &predicates,
        &[
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(4),
                kind: ConnectorPredicateDispositionKind::Unsupported,
            },
            ConnectorPredicateDisposition {
                predicate_id: ConnectorStaticPredicateId(4),
                kind: ConnectorPredicateDispositionKind::PruningOnly,
            },
        ],
    )
    .expect_err("duplicate ID is malformed connector output");
    assert_eq!(duplicate.kind(), ConnectorErrorKind::CorruptData);
}
