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

use novarocks_connector_api::connector::{
    ConnectorSplitPlanningMetrics, ConnectorSplitPlanningResult,
};
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorScalarType, ConnectorScalarValue, ConnectorStaticComparisonOp,
    ConnectorStaticPredicate, ConnectorStaticPredicateColumn, ConnectorStaticPredicateId,
    ConnectorStaticPredicateKind, validate_static_predicates,
};

#[test]
fn static_predicate_conformance_rejects_type_mismatch_and_invalid_planning_metrics() {
    let predicate = ConnectorStaticPredicate {
        id: ConnectorStaticPredicateId(4),
        column: ConnectorStaticPredicateColumn {
            field_ordinal: 2,
            data_type: ConnectorScalarType::Int32,
            nullable: false,
        },
        kind: ConnectorStaticPredicateKind::Comparison {
            op: ConnectorStaticComparisonOp::Eq,
            literal: ConnectorScalarValue::Int64(42),
        },
    };
    assert_eq!(
        validate_static_predicates(&[predicate])
            .expect_err("literal and column types must match")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );

    assert_eq!(
        ConnectorSplitPlanningResult::try_new(
            Vec::new(),
            ConnectorSplitPlanningMetrics {
                candidate_units_considered: 1,
                candidate_units_pruned: 2,
                ..ConnectorSplitPlanningMetrics::default()
            },
        )
        .expect_err("pruned candidates cannot exceed considered candidates")
        .kind(),
        ConnectorErrorKind::CorruptData
    );
}
