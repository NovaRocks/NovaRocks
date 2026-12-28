// SPDX-License-Identifier: Apache-2.0

use crate::scenario::ScenarioDeclaration;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) fn queries() -> Vec<String> {
    // Both originals grow aggregate states on A. An ungrouped sum aggregates
    // beside its scan and gathers straight into the result, so the first
    // original holds nothing on B or C. The other branches retain a nonempty
    // input before evaluating their projections.
    let summed = "SELECT sum(1) AS hits FROM memory_a.ns.input";
    let [b, c] = ["memory_b", "memory_c"].map(super::cluster_memory_limits::projected_branch);
    let session = "WITH SESSION novarocks_pipeline_dop = 1";
    vec![
        format!("{session} SELECT sum(hits) AS hits FROM ({summed}) input_rows"),
        format!(
            "{session} SELECT sum(hits) AS hits FROM ({summed} UNION ALL {b} UNION ALL {c}) branches"
        ),
    ]
}
