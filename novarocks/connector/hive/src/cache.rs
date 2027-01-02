// SPDX-License-Identifier: Apache-2.0

//! Raw HMS observations. Installation identity is local to this FE. Access
//! decisions, projections and effective partition predicates remain per use.
mod entry;
mod flush;
mod metastore;
mod statistics;
use entry::Cache;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext as Context,
};
use novarocks_connector_types::{
    ConnectorControlRuntimeId as Runtime, ConnectorError as Error, ConnectorErrorKind, TupleDomain,
};
use novarocks_hive_metastore::{
    Client, Database, Partition, Table, TableSummary, partition_values,
};
use statistics::Coverage;
use std::{
    collections::BTreeMap,
    hash::{Hash, Hasher},
    sync::{Arc, Mutex},
    time::Duration,
};

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy)]
pub(crate) struct Settings {
    pub ttl: Duration,
    pub stats_ttl: Duration,
    pub missing_stats: bool,
    pub refresh: Option<Duration>,
    pub refresh_max: usize,
    pub capacity: usize,
    pub query_capacity: usize,
    pub partitions: bool,
    pub missing: bool,
    pub missing_partitions: bool,
}

#[derive(Clone, Hash, Eq, PartialEq)]
struct Relation(String, String);
impl Relation {
    fn new(db: &str, table: &str) -> Self {
        Self(db.to_owned(), table.to_owned())
    }
}

#[derive(Clone, Eq, PartialEq)]
struct Filter {
    table: Relation,
    columns: Vec<String>,
    domain: TupleDomain<String>,
    parts: Option<Vec<String>>,
}
impl Hash for Filter {
    fn hash<H: Hasher>(&self, h: &mut H) {
        use novarocks_connector_types::ConnectorValue as Value;
        (&self.table, &self.columns, &self.parts).hash(h);
        // Numeric and range filters often have exactly the same wildcard
        // request. Mix their bounds into the hash without replacing exact
        // TupleDomain equality with the HMS string representation.
        for (column, domain) in self.domain.domains().into_iter().flatten() {
            column.hash(h);
            domain.null_allowed().hash(h);
            for range in domain.values().ranges() {
                for bound in [range.low(), range.high()] {
                    std::mem::discriminant(bound).hash(h);
                    if let Some(value) = bound.value() {
                        value.value_type().hash(h);
                        match value {
                            Value::Boolean(v) => v.hash(h),
                            Value::TinyInt(v) => v.hash(h),
                            Value::SmallInt(v) => v.hash(h),
                            Value::Integer(v) | Value::Date(v) => v.hash(h),
                            Value::BigInt(v)
                            | Value::TimestampMillis(v)
                            | Value::TimestampMicros(v)
                            | Value::TimestampNanos(v) => v.hash(h),
                            Value::Real(v) => v.to_bits().hash(h),
                            Value::Double(v) => v.to_bits().hash(h),
                            Value::Decimal { unscaled, .. } => unscaled.hash(h),
                            Value::Varchar(v) => v.hash(h),
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
struct PartitionKey {
    table: Relation,
    values: Vec<String>,
    name: Option<String>,
}
impl PartitionKey {
    fn named(table: &Relation, name: &str) -> Result<Self> {
        let values = partition_values(name).ok_or_else(|| {
            Error::new(
                ConnectorErrorKind::InvalidRequest,
                "Invalid Hive partition name",
            )
        })?;
        Ok(Self {
            table: table.clone(),
            values,
            name: Some(name.into()),
        })
    }
}
impl PartialEq for PartitionKey {
    fn eq(&self, other: &Self) -> bool {
        self.table == other.table && self.values == other.values
    }
}
impl Eq for PartitionKey {}
impl Hash for PartitionKey {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (&self.table, &self.values).hash(h)
    }
}

struct Layer {
    databases: Cache<(), Vec<String>>,
    database: Cache<String, Option<Database>>,
    tables: Cache<String, Vec<TableSummary>>,
    table: Cache<Relation, Option<Table>>,
    searches: Cache<(String, &'static str), Vec<String>>,
    filters: Cache<Filter, Option<Vec<String>>>,
    partitions: Cache<PartitionKey, Option<Partition>>,
    table_stats: Cache<Relation, Mutex<Coverage>>,
    partition_stats: Cache<PartitionKey, Mutex<Coverage>>,
}
impl Layer {
    fn new(settings: Settings, query: bool) -> Self {
        let limit = if query {
            settings.query_capacity
        } else {
            settings.capacity
        };
        let ttl = (!query).then_some(settings.ttl);
        let stats = (!query).then_some(settings.stats_ttl);
        let partitions = |ttl| {
            if query || settings.partitions {
                ttl
            } else {
                Some(Duration::ZERO)
            }
        };
        let refresh = settings.refresh;
        Self {
            databases: Cache::new(limit, ttl).with_refresh(refresh),
            database: Cache::new(limit, ttl).with_refresh(refresh),
            tables: Cache::new(limit, ttl).with_refresh(refresh),
            table: Cache::new(limit, ttl).with_refresh(refresh),
            searches: Cache::new(limit, ttl).with_refresh(refresh),
            filters: Cache::new(limit, partitions(ttl)).with_refresh(refresh),
            partitions: Cache::new(limit, partitions(ttl)),
            table_stats: Cache::new(limit, stats).with_refresh(refresh),
            partition_stats: Cache::new(limit, partitions(stats)),
        }
    }
}
#[derive(Default)]
struct Queries(Mutex<BTreeMap<Runtime, Arc<Layer>>>);

pub struct Metastore {
    runtime: Runtime,
    settings: Settings,
    shared: Arc<Layer>,
    client: Arc<Client>,
    permits: Arc<tokio::sync::Semaphore>,
    refreshes: Mutex<tokio::task::JoinSet<()>>,
}

impl Metastore {
    pub(crate) fn new(runtime: Runtime, settings: Settings, client: Arc<Client>) -> Self {
        Self {
            runtime,
            settings,
            shared: Arc::new(Layer::new(settings, false)),
            permits: Arc::new(tokio::sync::Semaphore::new(settings.refresh_max)),
            refreshes: Mutex::default(),
            client,
        }
    }
    fn query(&self, ctx: &Context) -> Arc<Layer> {
        let queries = ctx.request_scope_extension_or_insert_with(Queries::default);
        queries
            .0
            .lock()
            .expect("Hive request cache")
            .entry(self.runtime)
            .or_insert_with(|| Arc::new(Layer::new(self.settings, true)))
            .clone()
    }
    pub(crate) fn origins(
        &self,
    ) -> impl Iterator<Item = &novarocks_resource_api::ThriftServiceOrigin> {
        self.client.origins()
    }
}

#[cfg(test)]
mod tests;

impl Metastore {
    /// Clear this installation only. Already delivered observations still
    /// belong to their readers, including an original request in flight.
    pub fn invalidate_all(&self) {
        let c = &self.shared;
        c.databases.clear();
        c.database.clear();
        c.tables.clear();
        c.table.clear();
        c.searches.clear();
        c.filters.clear();
        c.partitions.clear();
        c.table_stats.clear();
        c.partition_stats.clear();
    }

    pub fn invalidate_table(&self, db: &str, name: &str) {
        let table = Relation::new(db, name);
        let c = &self.shared;
        c.table.remove(&table);
        c.table_stats.remove(&table);
        c.tables.remove(&table.0);
        c.searches.clear();
        self.invalidate_partitions(&table, None);
    }

    /// Match the original name carried by the holder. A by-value lookup
    /// does not know the metastore's partition-name spelling.
    pub fn invalidate_partition(&self, db: &str, name: &str, partition: &str) {
        self.invalidate_partitions(&Relation::new(db, name), Some(partition));
    }

    fn invalidate_partitions(&self, table: &Relation, partition: Option<&str>) {
        let selected = |k: &PartitionKey| {
            &k.table == table && partition.is_none_or(|name| k.name.as_deref() == Some(name))
        };
        self.shared
            .filters
            .invalidate(|filter| &filter.table == table);
        self.shared.partitions.invalidate(selected);
        self.shared.partition_stats.invalidate(selected);
    }
}
