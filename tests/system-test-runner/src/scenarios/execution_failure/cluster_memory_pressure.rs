// SPDX-License-Identifier: Apache-2.0

use crate::scenario::ScenarioDeclaration;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) fn queries() -> Vec<String> {
    // Both originals have a growing grouped aggregate on A. The other
    // branches retain a nonempty input before evaluating their projections.
    let grouped = "SELECT sum(1) AS hits FROM memory_a.ns.input GROUP BY row_no";
    let b = "SELECT strpos(rpad('x', width, 'x'), 'x') AS hits FROM memory_b.ns.input";
    let c = "SELECT strpos(rpad('x', width, 'x'), 'x') AS hits FROM memory_c.ns.input";
    let session = "WITH SESSION novarocks_pipeline_dop = 1";
    vec![
        format!("{session} SELECT sum(hits) AS hits FROM ({grouped}) grouped_rows"),
        format!(
            "{session} SELECT sum(hits) AS hits FROM ({grouped} UNION ALL {b} UNION ALL {c}) branches"
        ),
    ]
}
