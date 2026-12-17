// SPDX-License-Identifier: Apache-2.0
use super::cluster_memory::{branch, distributed};
use crate::scenario::ScenarioDeclaration;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) fn queries() -> Vec<String> {
    vec![branch(0, 1, 2), distributed()]
}
