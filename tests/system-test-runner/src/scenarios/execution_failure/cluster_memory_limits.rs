// SPDX-License-Identifier: Apache-2.0
use super::cluster_memory::distributed;
use crate::scenario::ScenarioDeclaration;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) const LIMIT_MB: u64 = 80;

pub(super) fn queries() -> Vec<String> {
    let body = distributed();
    vec![
        format!("WITH SESSION query_max_memory = '{LIMIT_MB}MB' {body}"),
        format!("WITH SESSION query_max_total_memory = '{LIMIT_MB}MB' {body}"),
        body,
    ]
}
