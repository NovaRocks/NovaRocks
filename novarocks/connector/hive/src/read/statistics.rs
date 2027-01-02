// SPDX-License-Identifier: Apache-2.0

//! The input is the original, authorized table together with the complete
//! selection prepared for this occurrence. Do not reopen it by table name.
use super::*;
use crate::properties::{self as setting, StatisticsSettings};
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_types::{ConnectorValue as Value, EstimateSource, SelectionStatistics};
use novarocks_hive_metastore::Parameters;
use std::{collections::BTreeMap, sync::Mutex};

mod column;
mod estimate;
mod metastore;
mod sample;
use column::Column;
type Fields = BTreeMap<String, Scalar>;

pub(crate) struct Bound {
    observation: Id,
    parameters: Option<Parameters>,
}

impl Bound {
    pub(crate) fn new(table: &novarocks_hive_metastore::Table) -> Self {
        Self {
            observation: uuid::Uuid::now_v7().into_bytes(),
            parameters: if table.partition_keys.as_ref().is_none_or(Vec::is_empty) {
                table.parameters.clone()
            } else {
                None
            },
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct CacheKey {
    observation: Id,
    settings: StatisticsSettings,
    columns: Vec<usize>,
    partitions: Vec<String>,
}

#[derive(Default)]
struct Estimates(Mutex<BTreeMap<CacheKey, SelectionStatistics>>);

struct Scan<'a> {
    catalog: &'a Catalog,
    request: &'a ConnectorRequestContext,
    db: &'a str,
    table: &'a str,
    settings: StatisticsSettings,
    data: Fields,
    keys: Fields,
}

#[derive(Debug)]
struct Corruption(&'static str);
#[derive(Debug)]
enum Failure {
    Read(Error),
    Corrupt(Corruption),
}
impl From<Corruption> for Failure {
    fn from(value: Corruption) -> Self {
        Self::Corrupt(value)
    }
}
impl From<Error> for Failure {
    fn from(value: Error) -> Self {
        Self::Read(value)
    }
}

impl StatisticsSettings {
    fn resolve(mut self, session: &ConnectorSession) -> Result<Self, Error> {
        let flag = |key, default| match session.property(key) {
            None => Ok(default),
            Some(Value::Boolean(v)) => Ok(*v),
            _ => Err(invalid()),
        };
        self.enabled = flag(setting::SESSION_STATISTICS, self.enabled)?;
        self.ignore_corrupt = flag(setting::SESSION_IGNORE_CORRUPT, self.ignore_corrupt)?;
        if let Some(value) = session.property(setting::SESSION_SAMPLE) {
            let Value::Integer(n) = value else {
                return Err(invalid());
            };
            if *n < 1 {
                return Err(invalid());
            }
            self.sample = *n as usize;
        }
        Ok(self)
    }
}

pub(super) async fn resolve(
    catalog: &Catalog,
    session: &ConnectorSession,
    table: &Table,
    columns: &[&Key],
    request: &ConnectorRequestContext,
) -> Result<SelectionStatistics, Error> {
    let settings = catalog.statistics.resolve(session)?;
    if !settings.enabled {
        return Ok(SelectionStatistics::Disabled);
    }
    if table.metadata_kind.is_some() {
        return Ok(SelectionStatistics::Incomplete);
    }
    let selected = if let Some(selection) = &table.partitions {
        let Some(complete) = selection.complete() else {
            return Ok(SelectionStatistics::Incomplete);
        };
        Some(complete)
    } else {
        None
    };
    let bound = table.statistics.as_ref().ok_or_else(invalid)?;
    let name = table.source.as_ref().ok_or_else(invalid)?;
    let mut scan = Scan {
        catalog,
        request,
        db: name.schema_name(),
        table: name.table_name(),
        settings,
        data: Fields::new(),
        keys: Fields::new(),
    };
    let mut requested = BTreeSet::new();
    for &&Key(id, index) in columns {
        if id != table.id {
            return Err(invalid());
        }
        if let Some(index) = index {
            requested.insert(index);
        }
    }
    for field in &table.columns {
        if requested.contains(&field.ordinal) {
            match field.ty {
                PhysicalType::File(HiveType::Scalar(ty)) => {
                    scan.data.insert(field.name.clone(), ty);
                }
                PhysicalType::Partition(ty) => {
                    scan.keys.insert(field.name.clone(), ty);
                }
                _ => {}
            }
        }
    }

    // The binding fixes the target and its column types. Equivalent scans
    // share only the estimate, never their engine predicates or StatsRef.
    let mut ids = Vec::new();
    if let Some((tuples, _)) = selected {
        for (id, _) in tuples {
            request.check_active()?;
            ids.push(id.as_str());
        }
        ids.sort_unstable();
    }
    let cache = request.request_scope_extension_or_insert_with(Estimates::default);
    let key = CacheKey {
        observation: bound.observation,
        settings,
        columns: requested.into_iter().collect(),
        partitions: ids.iter().map(|s| (*s).to_owned()).collect(),
    };
    if let Some(value) = cache
        .0
        .lock()
        .expect("Hive query estimates")
        .get(&key)
        .cloned()
    {
        return Ok(value);
    }

    let answer = scan.read(selected, &ids, bound).await;
    let statistics = match answer {
        Ok(value) => value,
        Err(Failure::Read(error)) => return Err(error),
        Err(Failure::Corrupt(_)) if settings.ignore_corrupt => {
            SelectionStatistics::IgnoredCorruption
        }
        Err(Failure::Corrupt(Corruption(reason))) => {
            return Err(Error::from_domain(
                Kind::CorruptData,
                novarocks_failure_types::connector_reason::HiveCorruptedColumnStatistics(format!(
                    "Corrupted statistics for {}.{}: {reason}",
                    scan.db, scan.table
                )),
            )
            .with_public_failure_detail());
        }
    };
    cache
        .0
        .lock()
        .expect("Hive query estimates")
        .insert(key, statistics.clone());
    Ok(statistics)
}

impl Scan<'_> {
    async fn read(
        &self,
        selected: Option<(&[partition::Tuple], bool)>,
        ids: &[&str],
        bound: &Bound,
    ) -> Result<SelectionStatistics, Failure> {
        let samples = match selected {
            None => metastore::unpartitioned(self, bound.parameters.as_ref()).await?,
            Some(([], _)) | Some((_, true)) => metastore::Samples::new(),
            Some(_) => metastore::partitioned(self, ids).await?,
        };
        for sample in samples.values() {
            for column in sample.columns.values() {
                column.validate(sample.rows)?;
            }
        }
        let estimate = self.estimate(selected.map(|(tuples, _)| tuples), &samples)?;
        Ok(SelectionStatistics::Estimated(Arc::new(estimate)))
    }
}
