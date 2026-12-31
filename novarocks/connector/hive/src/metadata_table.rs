// SPDX-License-Identifier: Apache-2.0

//! Column access for an already resolved Hive metadata relation.
use novarocks_access_control::TableName;

#[derive(Clone, Copy)]
pub enum MetadataTable {
    Partitions,
    Properties,
}

impl MetadataTable {
    pub(crate) fn suffix(self) -> &'static str {
        match self {
            Self::Partitions => "$partitions",
            Self::Properties => "$properties",
        }
    }

    pub fn access_name(self, schema: &str, base: &str) -> TableName {
        TableName::metadata_relation(schema, format!("{base}{}", self.suffix()), base)
    }
}
