// SPDX-License-Identifier: Apache-2.0

//! Read-only access to a selected Hive Metastore. Table formats own interpretation.

mod wire;

mod client;
mod endpoints;
mod error;
mod namespace;
mod response;
mod retry;
mod settings;
mod statistics;
mod tls;
mod transport;

pub use settings::ConfigurationError;
pub use transport::{Event, Observation};

pub use client::Client;
pub use error::{ErrorKind, MetastoreError, Method, Result};
pub use namespace::partition_values;
pub use response::{
    Database, Field, Parameters, Partition, Serde, Skew, SortColumn, Storage, Table, TableSummary,
};
pub use statistics::{
    Bounds, Column, ColumnStatistics, Decimal, PartitionStatistics, Statistics, Values,
};
