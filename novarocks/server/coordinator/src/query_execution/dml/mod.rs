//! Query-execution DML reverse ports, sealed write facts, and connector-neutral helpers.

pub mod add_files;
pub mod ctas;
pub mod delete;
pub(crate) mod iceberg_ctas;
pub(crate) mod iceberg_writer;
pub mod insert;
pub mod mutation;
pub(crate) mod mutation_flow;
mod mutation_match_read;
pub(crate) mod planning_cpu;
pub(crate) mod target_policy;
pub mod truncate;
