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

//! Derive host storage from the original tasks and independent control work.

use super::*;

#[test]
fn three_node_executions_pay_causal_predecessors_and_each_send_report() {
    let pumps = [
        (PayloadRef(NonZeroU64::MIN), PumpKind::SplitAssignment),
        (
            PayloadRef(NonZeroU64::new(2).unwrap()),
            PumpKind::DynamicFilters,
        ),
    ];
    let geometry = AttemptHostGeometry::derive(
        ScopeId::new(1).unwrap(),
        NonZeroUsize::new(3).unwrap(),
        137,
        4,
        &pumps,
        true,
        3,
    )
    .unwrap();
    let no_rf = AttemptHostGeometry::derive(
        ScopeId::new(1).unwrap(),
        NonZeroUsize::new(3).unwrap(),
        137,
        4,
        &pumps,
        true,
        0,
    )
    .unwrap();
    assert_eq!(geometry.transport_joins - no_rf.transport_joins, 3);
    assert_eq!(geometry.send_results, [140, 277]);
    assert_eq!(geometry.sources.mailbox[InputClass::Control.index()], 6);
    assert_eq!(geometry.sources.mailbox[InputClass::Ordinary.index()], 6);
    assert_eq!(
        geometry.sources.mailbox[InputClass::Lifecycle.index()],
        CAUSAL_INPUT_POSITIONS * geometry.transport_joins
            + 137 * 2
            + 3 * 2
            + 140
            + 277
            + 5
            + 3
            + CAUSAL_INPUT_POSITIONS
            + 1
    );
}

#[test]
fn independent_control_roles_survive_wide_original_task_batches() {
    let host = |count| {
        AttemptHostGeometry::derive(
            ScopeId::new(1).unwrap(),
            NonZeroUsize::MIN,
            count,
            4,
            &[],
            false,
            0,
        )
    };
    let one = host(1).unwrap();
    let wide = host(1024).unwrap();
    assert_eq!(one.send_results, [2, 4]);
    // Two possible sends plus four control positions, two subscription result positions,
    // one port, four independent calls and two alternating publications.
    assert_eq!(one.transport_joins, 2 + 4 + 2 + 1 + 4 + 2);
    assert_eq!(wide.send_results, [1025, 2049]);
    assert_eq!(wide.transport_joins - one.transport_joins, 1023 + 2045);
    let retained = AttemptHostGeometry::derive(
        ScopeId::new(1).unwrap(),
        NonZeroUsize::MIN,
        1,
        9,
        &[],
        false,
        0,
    )
    .unwrap();
    assert_eq!(retained.send_results, [2, 9]);
    assert!(host(usize::MAX).is_err());
}

#[test]
fn ordered_read_retirement_and_dispatch_fit_beyond_six_backends() {
    for node_execution_count in [7, 16, 128] {
        let config = AttemptHostGeometry::derive(
            ScopeId::new(1).unwrap(),
            NonZeroUsize::new(node_execution_count).unwrap(),
            node_execution_count,
            4,
            &[],
            false,
            0,
        )
        .unwrap()
        .runtime_config()
        .unwrap();
        // The ordered host must fit every read-progress role plus its
        // original writer and the independent Backend retirement visit.
        assert!(config.turn_budget >= node_execution_count + 2);
        let sources = config.mailbox.iter().sum::<usize>();
        assert!(config.turn_budget - sources >= config.max_step_work * sources);
    }
}
