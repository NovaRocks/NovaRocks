// SPDX-License-Identifier: Apache-2.0

//! Read-only Hive catalogs installed by exact role-local generation.
pub mod cache;
mod columns;
mod declaration;
mod discovery;
mod hidden;
pub mod metadata_table;
mod partition_name;
pub mod properties;
mod read;
pub mod role;
pub use read::{codec::ReadCompiler, read_io_geometry};

pub const CONNECTOR_NAME: &str = "hive";
