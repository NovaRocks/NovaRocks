// SPDX-License-Identifier: Apache-2.0

//! Column access for an already resolved Hive metadata relation.
use novarocks_access_control::TableName;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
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

use crate::columns::{Column, HiveType, Scalar, invalid, partition_columns};
use novarocks_connector_types::ConnectorError;
use novarocks_hive_metastore::{Parameters, Table};
use std::collections::BTreeSet;

impl MetadataTable {
    pub(crate) fn requested(name: &str) -> Option<(Self, &str)> {
        [Self::Partitions, Self::Properties]
            .into_iter()
            .find_map(|kind| {
                name.strip_suffix(kind.suffix())
                    .filter(|base| !base.is_empty())
                    .map(|base| (kind, base))
            })
    }

    pub(crate) fn provided(self, table: &Table) -> Result<bool, ConnectorError> {
        let param = |key| table.parameters.as_ref().and_then(|p| p.get(key));
        if param("table_type").is_some_and(|v| v.eq_ignore_ascii_case("iceberg"))
            || param("spark.sql.sources.provider").is_some_and(|v| v.eq_ignore_ascii_case("delta"))
        {
            return Ok(false);
        }
        if self == Self::Partitions {
            if crate::discovery::offline(table.parameters.as_ref()) {
                return Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "HIVE_TABLE_OFFLINE: Hive table is offline",
                )
                .with_public_failure_detail());
            }
            return Ok(table
                .partition_keys
                .as_ref()
                .is_some_and(|keys| !keys.is_empty()));
        }
        Ok(true)
    }

    pub(crate) fn columns(self, table: &Table) -> Result<Vec<Column>, ConnectorError> {
        match self {
            Self::Partitions => partition_columns(table),
            Self::Properties => {
                let mut seen = BTreeSet::new();
                properties(table.parameters.as_ref())
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, (key, _))| {
                        let name = key.to_lowercase();
                        if name.is_empty() || !seen.insert(name.clone()) {
                            return Err(invalid("Empty or duplicate Hive property column"));
                        }
                        Ok(Column {
                            name,
                            ordinal,
                            ty: HiveType::Scalar(Scalar::String),
                            comment: None,
                        })
                    })
                    .collect()
            }
        }
    }
}

/// Java String.compareTo orders UTF-16 code units. Keep the original value
/// paired with its key when applying SQL column-name folding.
pub(crate) fn properties(parameters: Option<&Parameters>) -> Vec<(&str, &str)> {
    let mut entries = parameters
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect::<Vec<_>>();
    entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
    entries
}
