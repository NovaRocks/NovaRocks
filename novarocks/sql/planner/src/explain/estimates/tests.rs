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

//! Check the exact text of node estimates, including unknown values.
//!
//! White-box: no public entry can set the number of a single estimate.

use super::*;
use crate::optimizer::statistics::KnownCosts;
use crate::planner::physical::PlannerConfidence;

fn stats(rows: f64, bytes: f64, rows_known: bool) -> PhysicalPlanStats {
    PhysicalPlanStats {
        row_layout: Vec::new(),
        output_row_count: rows,
        output_size_bytes: Some(bytes),
        rows_known,
        row_count_confidence: PlannerConfidence::Estimated,
        column_statistics: Default::default(),
        cost_estimate: None,
        reorder_cost: None,
        estimate_facts: Default::default(),
    }
}

fn cost(cpu: f64, memory: f64, network: f64) -> PlannerCostEstimate {
    PlannerCostEstimate {
        cpu_cost: cpu,
        memory_cost: memory,
        network_cost: network,
        known: KnownCosts::ALL,
    }
}

#[test]
fn numbers_follow_the_trino_format() {
    for (value, rows, bytes, cpu) in [
        (0.0, "0", "0B", "0"),
        (1_023.4, "1023", "1023B", "1023"),
        (1_024.0, "1024", "1kB", "1k"),
        // Halfway between two hundredths.
        (1_152.0, "1152", "1.13kB", "1.13k"),
        (1_536.0, "1536", "1.50kB", "1.50k"),
        (10_000.0, "10000", "9.77kB", "9.77k"),
        (1_048_575.0, "1048575", "1024.00kB", "1024.00k"),
        (16_777_216.0, "16777216", "16MB", "16M"),
        (
            1.5 * 2_f64.powi(60),
            "1729382256910270464",
            "1.50EB",
            "1.50E",
        ),
        (1.0e300, "9223372036854775807", "8EB", "8E"),
    ] {
        assert_eq!(
            node_estimates(&stats(value, value, true), Some(&cost(value, value, value))).unwrap(),
            format!("{{rows: {rows} ({bytes}), cpu: {cpu}, memory: {bytes}, network: {bytes}}}"),
        );
    }
}

#[test]
fn each_unknown_value_prints_a_question_mark() {
    let mut scan = cost(5.0, 0.0, 0.0);
    scan.known.cpu = false;
    assert_eq!(
        node_estimates(&stats(1000.0, 9000.0, false), Some(&scan)).unwrap(),
        "{rows: ? (?), cpu: ?, memory: 0B, network: 0B}"
    );
    assert_eq!(
        node_estimates(&stats(1.0, 9.0, true), None).unwrap(),
        "{rows: 1 (9B), cpu: ?, memory: ?, network: ?}"
    );
}

#[test]
fn a_node_with_nothing_known_has_no_estimates() {
    let unknown = PlannerCostEstimate {
        known: KnownCosts {
            cpu: false,
            memory: false,
            network: false,
        },
        ..cost(1.0, 2.0, 3.0)
    };
    assert_eq!(
        node_estimates(&stats(1.0, 9.0, false), Some(&unknown)),
        None
    );
    assert_eq!(node_estimates(&stats(1.0, 9.0, false), None), None);
}
