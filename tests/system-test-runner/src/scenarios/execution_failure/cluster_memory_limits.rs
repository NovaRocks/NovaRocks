// SPDX-License-Identifier: Apache-2.0

use super::cluster_memory::UNIT_BYTES;
use crate::scenario::ScenarioDeclaration;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) const LIMIT_MB: u64 = 14 * UNIT_BYTES / (1 << 20);

/// Count the rows of one catalog behind a projection of its input.
///
/// Each Worker serves one catalog, so a branch must end its scan fragment
/// before the union. Grouping by the projected value does that and keeps the
/// projection as its own operator, where the Task is held. The value is
/// always one, so each branch still returns a single row.
pub(super) fn projected_branch(catalog: &str) -> String {
    format!(
        "SELECT count(*) AS hits FROM {catalog}.ns.input GROUP BY strpos(rpad('x', width, 'x'), 'x')"
    )
}

pub(super) fn queries() -> Vec<String> {
    let inputs = ["memory_a", "memory_b", "memory_c"].map(projected_branch);
    let body = format!(
        "SELECT sum(hits) AS hits FROM ({}) branches",
        inputs.join(" UNION ALL ")
    );
    let session = "WITH SESSION novarocks_pipeline_dop = 1";
    vec![
        format!("{session}, query_max_memory = '{LIMIT_MB}MB' {body}"),
        format!("{session}, query_max_total_memory = '{LIMIT_MB}MB' {body}"),
        format!("{session} {body}"),
    ]
}

// The fixture limit is a whole number of MiB and below the default global
// limit. Airlift renders it using the largest binary unit, to hundredths.
pub(super) fn message(reason: &str) -> String {
    let limit = if LIMIT_MB < 1024 {
        format!("{LIMIT_MB}MB")
    } else if LIMIT_MB.is_multiple_of(1024) {
        format!("{}GB", LIMIT_MB / 1024)
    } else {
        let rounded = (LIMIT_MB * 100 + 512) / 1024;
        format!("{}.{:02}GB", rounded / 100, rounded % 100)
    };
    format!("Query exceeded distributed {reason} memory limit of {limit}")
}
