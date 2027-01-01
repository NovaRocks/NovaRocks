// SPDX-License-Identifier: Apache-2.0

//! Preserve the metastore name through selection and loading. The file
//! directory and row values always come from the selected descriptor.
mod projection;
mod selection;
#[cfg(test)]
mod tests;
mod value;
use super::*;
use crate::discovery::offline;
use futures::stream::BoxStream;
use novarocks_fs::FileCancellation;
use novarocks_hive_metastore::{Parameters, Partition, partition_values};
use projection::Projection;
use selection::Origin;
pub(super) use selection::Prepared;
use std::collections::BTreeMap;
pub(super) use value::{Constant, KeyType};

pub(super) fn projection_settings<'a>(
    table: &'a novarocks_hive_metastore::Table,
    storage: &'a Storage,
    allowed: bool,
) -> Result<Option<(&'a Parameters, &'a Storage)>, Error> {
    if !allowed {
        return Ok(None);
    }
    let Some(properties) = projection::enabled(table.parameters.as_ref()) else {
        return Ok(None);
    };
    if table.partition_keys.as_ref().is_none_or(Vec::is_empty) {
        return Err(Error::invalid_column_property(
            "Partition projection cannot be enabled on a table that is not partitioned".into(),
        ));
    }
    Ok(Some((properties, storage)))
}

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
    pub(super) directory: Directory,
    pub(super) values: BTreeMap<usize, String>,
}

impl Selected {
    pub(super) fn heap_bytes(&self) -> usize {
        self.name.len()
            + self.directory.location().len()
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
}

impl Prepared {
    pub(super) fn load<'a>(
        &'a self,
        listing: &'a Listing,
        request: &'a ConnectorRequestContext,
        stop: &'a FileCancellation,
        table: &'a Table,
    ) -> BoxStream<'a, Result<Selected, Error>> {
        Box::pin(async_stream::try_stream! {
            let mut names = self.names(stop);
            let mut loaded = 0usize;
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
                    batch.push(name?);
                    if batch.len() == size {
                        break;
                    }
                }
                if batch.is_empty() {
                    break;
                }
                stop.check()?;
                let mut details = match &self.origin {
                    Origin::Metastore(_) => listing.client
                        .partitions_by_names(request, &self.plan.schema, &self.plan.table, &batch)
                        .await.map_err(Error::from)?.ok_or_else(dropped)?,
                    Origin::Projected(_) => BTreeMap::new(),
                };
                for name in batch {
                    stop.check()?;
                    let part = match &self.origin {
                        Origin::Projected(projection) => projection.partition(&self.plan,&name)?,
                        Origin::Metastore(_) => details.remove(&name).flatten().ok_or_else(dropped)?,
                    };
                    // Count individual metadata pulls, independent of batch size,
                    // file count, and the number of emitted splits.
                    loaded += 1;
                    if loaded > self.limit {
                        Err(Error::hive_partition_limit(&self.plan.schema, &self.plan.table, self.limit))?;
                    }
                    yield self.plan.select(name, part, &projected)?;
                }
                size = (size * 2).min(100);
            }
        })
    }
}
