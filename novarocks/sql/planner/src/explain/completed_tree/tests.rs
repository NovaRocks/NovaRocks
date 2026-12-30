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

//! The private display index can represent widened, sparse, multi-column
//! offers independently of which shapes the current optimizer extracts.

mod rendering;

use std::collections::BTreeMap;

use crate::compiler::ScanFilterDecision;
use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition;
use novarocks_connector_types::{ConnectorValue, Constraint, Domain, TupleDomain};
use novarocks_physical_plan::ConnectorReadOccurrenceId;

use super::{ExplainRenderBudget, ExplainRenderOutput};
use crate::compiler::{ConnectorConstraintDisplay, ConnectorFilterDisplay, fixtures};
use crate::explain::completed::render_connector_filter;

#[test]
fn raw_exact_can_retain_every_original_expression_including_an_empty_summary() {
    let scan = ConnectorReadOccurrenceId::new(5);
    let original = |summary, exact_eligible| ConnectorConstraintDisplay {
        constraint: Constraint::of_summary(summary),
        extraction_exact: true,
        exact_eligible,
        guarantee: ScanFilterDecision::PruningOnly,
    };
    let domain = TupleDomain::with_column_domains(BTreeMap::from([
        (
            1,
            Domain::single_value(ConnectorValue::Integer(42)).unwrap(),
        ),
        (
            0,
            Domain::single_value(ConnectorValue::Varchar("x\n\"".into())).unwrap(),
        ),
    ]))
    .unwrap();
    let display = ConnectorFilterDisplay {
        remote_operations: vec![],
        estimate_origin: Default::default(),
        disposition: Some(ReadPushdownDisposition::Exact),
        columns: Box::from(["c\n".into(), "qty".into()]),
        predicates: BTreeMap::from([
            (
                fixtures::connector_predicate_occurrence(12),
                original(TupleDomain::none(), true),
            ),
            (
                fixtures::connector_predicate_occurrence(4),
                original(domain, false),
            ),
        ]),
    };
    let filters = BTreeMap::from([(scan, display)]);
    let mut lines = ExplainRenderOutput::new(ExplainRenderBudget::default());
    render_connector_filter(Some(&filters), scan, "", &mut lines).unwrap();
    let lines = lines.finish();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0], "connector-filter scan=cr5 disposition=exact");
    assert!(
        lines[1].contains(r#"occurrence=4 column="c\n" ordinal=0 values=["x\n\"","x\n\""]"#),
        "{lines:?}"
    );
    assert!(lines[2].contains("occurrence=4 column=qty ordinal=1 values=[42,42]"));
    assert!(lines[1..3].iter().all(|line| {
        line.ends_with("exact_eligible=false sql_guarantee=pruning-only extraction_exact=true")
    }));
    assert!(
        lines[3]
            .ends_with("occurrence=12 summary=none exact_eligible=true sql_guarantee=pruning-only extraction_exact=true")
    );
}
