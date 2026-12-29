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

use super::*;
use crate::optimizer::statistics::{CostEstimate, KnownCosts, Statistics};
use serde_json::json;

#[test]
fn absence_is_stable_for_deduplication_and_distinct_from_a_known_zero() {
    let missing = IoEstimate::default();
    assert_eq!(missing, IoEstimate::default());
    assert_eq!(
        serde_json::to_value(&missing).unwrap(),
        json!({
            "outputRowCount": "NaN",
            "outputSizeInBytes": "NaN",
            "cpuCost": "NaN",
            "maxMemory": "NaN",
            "networkCost": "NaN"
        })
    );
    let zero = IoEstimate {
        cpu_cost: Some(0.),
        ..Default::default()
    };
    assert_ne!(zero, missing);
    assert_eq!(serde_json::to_value(zero).unwrap()["cpuCost"], 0.);
}

#[test]
fn unknown_cost_dimensions_are_independent_and_output_preserves_fractions() {
    let selected = SelectedEstimate::freeze(
        &Statistics {
            output_row_count: 2.75,
            ..Default::default()
        },
        &CostEstimate {
            cpu_cost: 12.75,
            memory_cost: 412.,
            network_cost: 77.,
            known: KnownCosts {
                cpu: true,
                memory: true,
                network: false,
            },
        },
        false,
    );
    let value = serde_json::to_value(IoEstimate::from(&selected)).unwrap();
    assert_eq!(value["outputRowCount"], 2.75);
    assert_eq!(value["cpuCost"], 12.75);
    assert_eq!(value["maxMemory"], "NaN");
    assert_eq!(value["networkCost"], "NaN");
}

#[test]
fn known_cost_without_a_row_count_survives_for_a_scan() {
    let selected = SelectedEstimate::freeze(
        &Statistics {
            grounded_rows: crate::optimizer::statistics::GroundedRows::MissingBase,
            output_row_count: 100_000.,
            ..Default::default()
        },
        &CostEstimate {
            cpu_cost: 47.125,
            memory_cost: 777.,
            known: KnownCosts {
                memory: false,
                ..KnownCosts::ALL
            },
            ..Default::default()
        },
        true,
    );
    assert_eq!(
        serde_json::to_value(IoEstimate::from(&selected)).unwrap(),
        json!({
            "outputRowCount": "NaN",
            "outputSizeInBytes": "NaN",
            "cpuCost": 47.125,
            "maxMemory": "NaN",
            "networkCost": 0.
        })
    );
}
