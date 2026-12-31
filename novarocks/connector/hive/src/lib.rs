// SPDX-License-Identifier: Apache-2.0

//! Read-only Hive catalogs installed by exact role-local generation.
mod columns;
mod discovery;
pub mod properties;
pub mod role;

pub const CONNECTOR_NAME: &str = "hive";
