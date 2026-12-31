// SPDX-License-Identifier: Apache-2.0

//! Preserve the metastore name through selection and loading. The file
//! directory and row values always come from the selected descriptor.
#[cfg(test)]
mod tests;
mod value;
use super::*;
use crate::discovery::{offline, service};
use futures::stream::BoxStream;
use novarocks_fs::FileCancellation;
use novarocks_hive_metastore::{Parameters, Partition, partition_values};
use std::collections::BTreeMap;
pub(super) use value::{Constant, KeyType};

pub(super) struct Plan {
    schema: String,
    table: String,
    data: Vec<FieldRead>,
    pub(super) keys: Vec<FieldRead>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selected {
    pub(super) name: String,
    pub(super) directory: String,
    pub(super) values: BTreeMap<usize, String>,
}

impl Selected {
    pub(super) fn heap_bytes(&self) -> usize {
        self.name.len()
            + self.directory.len()
            + self
                .values
                .values()
                .map(|v| v.len() + size_of::<(usize, String)>())
                .sum::<usize>()
    }
}

pub(super) fn blocked(p: Option<&Parameters>) -> bool {
    p.and_then(|p| p.get("object_not_readable"))
        .is_some_and(|v| !v.is_empty())
}

fn dropped() -> Error {
    Error::new(
        Kind::NotFound,
        "HIVE_PARTITION_DROPPED_DURING_QUERY: Selected partition disappeared",
    )
    .with_public_failure_detail()
}

impl Plan {
    pub(super) fn bind(
        table: &novarocks_hive_metastore::Table,
        data: &[FieldRead],
        keys: &[novarocks_hive_metastore::Field],
    ) -> Result<Self, Error> {
        let keys = keys
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let ty = KeyType::bind(
                    field
                        .hive_type
                        .as_deref()
                        .ok_or_else(|| bad_metadata("Missing Hive partition type"))?,
                )?;
                Ok(FieldRead {
                    name: field
                        .name
                        .as_ref()
                        .ok_or_else(|| bad_metadata("Missing Hive partition name"))?
                        .to_lowercase(),
                    ordinal: data.len() + i,
                    ty: PhysicalType::Partition(ty),
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self {
            schema: table.database.clone(),
            table: table.name.clone(),
            data: data.to_vec(),
            keys,
        })
    }
    fn matches(&self, name: &str, id: Id, filter: &Constraint<Key>) -> Result<bool, Error> {
        let values =
            partition_values(name).ok_or_else(|| bad_metadata("Malformed Hive partition name"))?;
        if values.len() != self.keys.len() {
            return Err(bad_metadata("Wrong Hive partition key count"));
        }
        let mut keep = true;
        for (field, raw) in self.keys.iter().zip(values) {
            let PhysicalType::Partition(ty) = field.ty else {
                return Err(invalid());
            };
            let value = ty.candidate(&raw)?;
            if let Some(domain) = filter.summary().domain_for(&Key(id, Some(field.ordinal)))
                && let [range] = domain.values().ranges()
                && let Some(expected) = range.single_value()
            {
                keep &= match value {
                    None => domain.null_allowed(),
                    Some(v) => v == *expected,
                };
            }
        }
        Ok(keep)
    }
    fn select(
        &self,
        name: String,
        part: Partition,
        requested: &BTreeSet<usize>,
    ) -> Result<Selected, Error> {
        if offline(part.parameters.as_ref()) {
            return Err(unavailable(
                "HIVE_PARTITION_OFFLINE: Hive partition is offline",
            ));
        }
        if blocked(part.parameters.as_ref()) {
            return Err(unavailable(
                "HIVE_PARTITION_NOT_READABLE: Hive partition is not readable",
            ));
        }
        let storage = part
            .storage
            .as_ref()
            .ok_or_else(|| bad_metadata("Missing Hive partition storage descriptor"))?;
        check_layout(storage)?;
        let directory = parquet_directory(storage)?;
        if data_columns(storage)? != self.data {
            return Err(unavailable("Hive partition schema differs from the table"));
        }
        if part.values.len() != self.keys.len() {
            return Err(bad_metadata("Incorrect Hive partition value count"));
        }
        let values = self
            .keys
            .iter()
            .zip(part.values)
            .filter(|(field, _)| requested.contains(&field.ordinal))
            .map(|(field, raw)| (field.ordinal, raw))
            .collect();
        Ok(Selected {
            name,
            directory,
            values,
        })
    }
    pub(super) fn load<'a>(
        &'a self,
        listing: &'a Listing,
        request: &'a ConnectorRequestContext,
        stop: &'a FileCancellation,
        table: &'a Table,
        filter: &'a Constraint<Key>,
    ) -> BoxStream<'a, Result<Selected, Error>> {
        Box::pin(async_stream::try_stream! {
            if filter.summary().is_none() {
                return;
            }
            stop.check()?;
            let names = listing.client
                .partition_names(request, &self.schema, &self.table, None)
                .await.map_err(service)?
                .ok_or_else(|| Error::new(Kind::NotFound, "Hive table disappeared while listing partitions"))?;
            let mut names = names.into_iter();
            let projected = table.columns.iter()
                .filter(|c| matches!(c.ty, PhysicalType::Partition(_)))
                .map(|c| c.ordinal)
                .collect();
            // HiveConfig and HiveSplitManager.partitionExponentially in Trino 484.
            let mut size = 10;
            loop {
                let mut batch = Vec::with_capacity(size);
                for name in names.by_ref() {
                    stop.check()?;
                    if self.matches(&name, table.id, filter)? {
                        batch.push(name);
                        if batch.len() == size {
                            break;
                        }
                    }
                }
                if batch.is_empty() {
                    break;
                }
                stop.check()?;
                let mut details = listing.client
                    .partitions_by_names(request, &self.schema, &self.table, &batch)
                    .await.map_err(service)?.ok_or_else(dropped)?;
                for name in batch {
                    stop.check()?;
                    let part = details.remove(&name).flatten().ok_or_else(dropped)?;
                    yield self.select(name, part, &projected)?;
                }
                size = (size * 2).min(100);
            }
        })
    }
}
