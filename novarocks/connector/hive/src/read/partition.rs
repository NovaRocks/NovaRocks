// SPDX-License-Identifier: Apache-2.0

//! Preserve the metastore name through selection and loading. The file
//! directory and row values always come from the selected descriptor.
mod mapping;
mod projection;
mod selection;
#[cfg(test)]
mod tests;
mod value;
use super::*;
use crate::discovery::offline;
use futures::stream::BoxStream;
use novarocks_connector_types::ConnectorValueType;
use novarocks_fs::FileCancellation;
use novarocks_hive_metastore::{Parameters, Partition, partition_values};
use projection::Projection;
use selection::{Domains, Origin};
pub(super) use selection::{MetadataPartitions, Prepared, Tuple};
use std::collections::BTreeMap;
pub(super) use value::{Constant, KeyType, exact_decimal};

// $partitions exposes the key parsed from the name, including its distinct
// empty-value and null rules. File prefill reads descriptor values instead.
pub(super) fn metadata_value(
    ty: KeyType,
    raw: &str,
) -> Result<Option<novarocks_connector_types::ConnectorValue>, Error> {
    ty.candidate(raw)
}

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
    partition_names: bool,
    line_settings: Parameters,
    pub(super) keys: Vec<FieldRead>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selected {
    #[serde(skip)]
    pub(super) splittable: bool,
    pub(super) name: String,
    pub(super) directory: Directory,
    pub(super) values: BTreeMap<usize, String>,
    pub(super) sources: BTreeMap<usize, HiveType>,
}

impl Selected {
    pub(super) fn heap_bytes(&self) -> usize {
        self.name.len()
            + self
                .sources
                .values()
                .map(|t| size_of::<(usize, HiveType)>() + t.heap_bytes())
                .sum::<usize>()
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

impl Plan {
    pub(super) fn bind(
        table: &novarocks_hive_metastore::Table,
        width: usize,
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
                    paths: Vec::new(),
                    name: field
                        .name
                        .as_ref()
                        .ok_or_else(|| bad_metadata("Missing Hive partition name"))?
                        .to_lowercase(),
                    ordinal: width + i,
                    ty: PhysicalType::Partition(ty),
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self {
            schema: table.database.clone(),
            table: table.name.clone(),
            partition_names: table.storage.as_ref().is_some_and(|sd| {
                matches!(
                    sd.input_format.as_deref(),
                    Some(
                        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
                            | "parquet.hive.DeprecatedParquetInputFormat"
                            | "parquet.hive.MapredParquetInputFormat"
                    )
                )
            }),
            line_settings: table
                .parameters
                .iter()
                .flat_map(|p| p.iter())
                .filter(|(key, _)| matches!(key.as_str(), splits::HEADER | splits::FOOTER))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            keys,
        })
    }
    fn select(
        &self,
        name: String,
        part: Partition,
        table: &Table,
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
        let fields = storage
            .columns
            .as_deref()
            .ok_or_else(|| bad_metadata("Missing Hive partition columns"))?;
        let sources = mapping::sources(
            &table.columns,
            fields,
            table.by_name && self.partition_names,
        )?;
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
            splittable: splits::can_split(Some(&self.line_settings), storage)?,
            name,
            directory,
            sources,
            values,
        })
    }
}

// HiveSplitManager.partitionExponentially in Trino 484. Count candidate
// names, not the number left after filtering the resulting window.
fn batches<'a>(
    mut names: impl Iterator<Item = Result<String, Error>> + 'a,
    mut size: usize,
    max: usize,
    stop: &'a FileCancellation,
) -> impl Iterator<Item = Result<Vec<String>, Error>> + 'a {
    std::iter::from_fn(move || {
        let batch = names
            .by_ref()
            .take(size)
            .map(|name| {
                stop.check()?;
                name
            })
            .collect::<Result<Vec<_>, Error>>();
        size = size.saturating_mul(2).min(max);
        if matches!(&batch, Ok(values) if values.is_empty()) {
            None
        } else {
            Some(batch)
        }
    })
}

impl Plan {
    fn filter_batch(
        &self,
        names: Vec<String>,
        current: &Domains,
        stop: &FileCancellation,
    ) -> Result<Vec<String>, Error> {
        if current.is_all() {
            return Ok(names);
        }
        let mut kept = Vec::new();
        for name in names {
            stop.check()?;
            if self.matching(&name, current)?.is_some() {
                kept.push(name);
            }
        }
        Ok(kept)
    }
}

impl Prepared {
    pub(super) fn allows(&self, selected: &Selected, current: &Domains) -> Result<bool, Error> {
        Ok(current.is_all() || self.plan.matching(&selected.name, current)?.is_some())
    }
    pub(super) fn filter_columns(
        &self,
        id: Id,
        requested: &BTreeSet<Key>,
        assignments: &[Assignment<Key>],
    ) -> BTreeMap<Key, (String, ConnectorValueType)> {
        let keys: BTreeMap<_, _> = self
            .plan
            .keys
            .iter()
            .map(|key| (Key(id, Some(key.ordinal)), &key.name))
            .collect();
        assignments
            .iter()
            .filter(|assignment| requested.contains(assignment.column()))
            .filter_map(|assignment| {
                let handle = assignment.column();
                let name = *keys.get(handle)?;
                Some((handle.clone(), (name.clone(), assignment.value_type())))
            })
            .collect()
    }

    pub(super) fn load<'a>(
        &'a self,
        listing: &'a Listing,
        request: &'a ConnectorRequestContext,
        stop: &'a FileCancellation,
        table: &'a Table,
        filter: &'a tokio::sync::watch::Receiver<Domains>,
    ) -> BoxStream<'a, Result<Selected, Error>> {
        Box::pin(async_stream::try_stream! {
            let names = self.names(stop);
            let mut loaded = 0usize;
            let projected = table.columns.iter()
                .filter(|c| matches!(c.ty, PhysicalType::Partition(_)))
                .map(|c| c.ordinal)
                .collect();
            let windows = batches(names, listing.loaders.first_batch, listing.loaders.max_batch, stop);
            for window in windows {
                let batch = window?;
                // Wait for catalog capacity before sampling the current domain.
                // An empty filtered batch still consumes its original name window.
                let slot = listing.acquire(stop).await?;
                let filtered = self.plan.filter_batch(batch, &filter.borrow(), stop);
                let batch = filtered?;
                if batch.is_empty() {
                    continue;
                }
                let mut details = match &self.origin {
                    Origin::Metastore(_) => listing.client
                        .partitions_by_names(request, &self.plan.schema, &self.plan.table, &batch)
                        .await?.ok_or_else(Error::hive_partition_dropped)?,
                    Origin::Projected(_) => BTreeMap::new(),
                };
                drop(slot);
                for name in batch {
                    stop.check()?;
                    let part = match &self.origin {
                        Origin::Projected(projection) => projection.partition(&self.plan,&name)?,
                        Origin::Metastore(_) => details.remove(&name).flatten().ok_or_else(Error::hive_partition_dropped)?,
                    };
                    // Count individual metadata pulls, independent of batch size,
                    // file count, and the number of emitted splits.
                    loaded += 1;
                    if loaded > self.limit {
                        Err(Error::hive_partition_limit(&self.plan.schema, &self.plan.table, self.limit))?;
                    }
                    // Validate the actual response even if the scan narrowed
                    // during the call. A late exclusion never refunds a pull.
                    let selected = self.plan.select(name, part, table, &projected)?;
                    let keep = self.allows(&selected, &filter.borrow());
                    if keep? {
                        yield selected;
                    }
                }
            }
        })
    }
}
