// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0481 (docs/adr/ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use crate::namespace::{database, partition_values};
use crate::response::{Database, Field, Partition, Table, TableSummary};
use crate::retry::Budget;
use crate::statistics::{self, ColumnStatistics, PartitionStatistics, Statistics};
use crate::wire::generated as rpc;
use crate::{ErrorKind, MetastoreError, Method, Result, transport};
use crate::{
    settings::{ConfigurationError, Settings},
    transport::{Observation, Observer},
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_resource_api::ThriftServiceOrigin;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// One installation, with its own credentials, health and method negotiation.
pub struct Client {
    settings: Settings,
    observe: Option<Observer>,
    legacy_table: AtomicBool,
}

type Reply<T> = Result<Option<T>>;

impl Client {
    /// Read properties from the installing role. The source and passwords
    /// are only needed while preparing the TLS client.
    pub fn from_properties<'a>(
        get: impl Fn(&str) -> Option<&'a str>,
    ) -> std::result::Result<Self, ConfigurationError> {
        Ok(Self {
            settings: Settings::parse(get)?,
            observe: None,
            legacy_table: AtomicBool::new(false),
        })
    }

    /// Workers check the shared catalog contract without loading coordinator TLS files.
    pub fn validate_public_properties<'a>(
        get: impl Fn(&str) -> Option<&'a str>,
    ) -> std::result::Result<(), ConfigurationError> {
        Settings::parse_for_role(get, false).map(|_| ())
    }

    /// Routes available for planning. Each attempt still admits its selected endpoint.
    pub fn origins(&self) -> impl Iterator<Item = &ThriftServiceOrigin> {
        self.settings.endpoints.iter().map(|e| &e.origin)
    }

    /// Observe connection attempts and the first bytes accepted for each RPC.
    /// The observer runs synchronously and must not block.
    pub fn with_observer(mut self, observe: impl Fn(Observation) + Send + Sync + 'static) -> Self {
        self.observe = Some(Arc::new(observe));
        self
    }

    fn invalid(
        origin: &ThriftServiceOrigin,
        method: Method,
        reason: &'static str,
    ) -> MetastoreError {
        MetastoreError::new(origin, method, ErrorKind::InvalidResponse, reason)
    }

    fn qualified(&self, db: &str) -> String {
        database(self.settings.catalog.as_deref(), Some(db))
    }

    fn check_catalog(
        &self,
        origin: &ThriftServiceOrigin,
        method: Method,
        actual: Option<&str>,
    ) -> Result<()> {
        if let Some(selected) = self.settings.catalog.as_deref()
            && !actual.is_some_and(|name| selected.eq_ignore_ascii_case(name))
        {
            return Err(Self::invalid(
                origin,
                method,
                "HMS returned a different or absent catalog",
            ));
        }
        Ok(())
    }

    async fn send<T: Send + 'static>(
        &self,
        ctx: &ConnectorRequestContext,
        method: Method,
        call: impl FnOnce(&mut dyn rpc::TMetastoreSyncClient) -> thrift::Result<T>
        + Clone
        + Send
        + 'static,
    ) -> Result<(ThriftServiceOrigin, T)> {
        self.send_in(ctx, &mut Budget::new(), method, call).await
    }

    async fn send_in<T: Send + 'static>(
        &self,
        ctx: &ConnectorRequestContext,
        budget: &mut Budget,
        method: Method,
        call: impl FnOnce(&mut dyn rpc::TMetastoreSyncClient) -> thrift::Result<T>
        + Clone
        + Send
        + 'static,
    ) -> Result<(ThriftServiceOrigin, T)> {
        loop {
            match transport::round(
                ctx,
                &self.settings,
                method,
                budget.round,
                self.observe.as_ref(),
                &call,
            )
            .await
            {
                Ok(reply) => return Ok(reply),
                Err(error) => {
                    budget
                        .after_failure(ctx, &self.settings.retry, error)
                        .await?
                }
            }
        }
    }

    pub async fn databases(&self, ctx: &ConnectorRequestContext) -> Result<Vec<String>> {
        let (_, names) = if let Some(name) = self.settings.catalog.as_deref() {
            let pattern = database(Some(name), None);
            self.send(ctx, Method::GetDatabases, move |c| c.get_databases(pattern))
                .await
        } else {
            self.send(ctx, Method::GetAllDatabases, |c| c.get_all_databases())
                .await
        }?;
        Ok(names)
    }

    pub async fn database(&self, ctx: &ConnectorRequestContext, db: &str) -> Reply<Database> {
        let method = Method::GetDatabase;
        let name = self.qualified(db);
        let Some((origin, data)) =
            optional(self.send(ctx, method, move |c| c.get_database(name)).await)?
        else {
            return Ok(None);
        };
        self.check_catalog(&origin, method, data.catalog_name.as_deref())?;
        let database = Database::try_from(data).map_err(|e| Self::invalid(&origin, method, e))?;
        if !database.name.eq_ignore_ascii_case(db) {
            return Err(Self::invalid(
                &origin,
                method,
                "HMS returned a different database",
            ));
        }
        Ok(Some(database))
    }

    pub async fn tables(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
    ) -> Result<Vec<TableSummary>> {
        let method = Method::GetTableMeta;
        // The service accepts patterns. Preserve the literal database even
        // for databases containing a wildcard or an alternative separator.
        let pattern = self.qualified(&db.replace('|', "*"));
        let (origin, tables) = self
            .send(ctx, method, move |c| {
                c.get_table_meta(pattern, "*".into(), vec![])
            })
            .await?;
        tables
            .into_iter()
            .filter(|table| table.db_name.eq_ignore_ascii_case(db))
            .map(|table| {
                // Hive 3.1.3 filters by catalog in ObjectStore.getTableMeta,
                // but leaves the optional catalog field unset on the summaries.
                if table.cat_name.is_some() {
                    self.check_catalog(&origin, method, table.cat_name.as_deref())?;
                }
                Ok(TableSummary::from(table))
            })
            .collect()
    }

    /// Execute a connector-defined HMS predicate in the selected catalog.
    /// The filter is a literal, never interpolated SQL or user input.
    pub async fn table_names_by_filter(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        filter: &'static str,
    ) -> Result<Vec<String>> {
        let name = self.qualified(db);
        let (_, names) = self
            .send(ctx, Method::GetTableNamesByFilter, move |client| {
                client.get_table_names_by_filter(name, filter.to_owned(), -1)
            })
            .await?;
        Ok(names)
    }

    pub async fn table(&self, ctx: &ConnectorRequestContext, db: &str, name: &str) -> Reply<Table> {
        let mut budget = Budget::new();
        if !self.legacy_table.load(Ordering::Relaxed) {
            let method = Method::GetTableRequest;
            let request = rpc::GetTableRequest::new(
                db.to_owned(),
                name.to_owned(),
                rpc::ClientCapabilities::new(vec![rpc::ClientCapability::INSERT_ONLY_TABLES]),
                self.settings.catalog.clone(),
            );
            let reply = self
                .send_in(ctx, &mut budget, method, move |c| c.get_table_req(request))
                .await;
            match optional(reply) {
                Err(e) if e.method == method && e.kind == ErrorKind::UnknownMethod => {
                    self.legacy_table.store(true, Ordering::Relaxed);
                }
                other => {
                    return other?
                        .map(|(origin, r)| self.decode_table(&origin, method, db, name, r.table))
                        .transpose();
                }
            }
        }
        let method = Method::GetTable;
        let (database, table) = (self.qualified(db), name.to_owned());
        let reply = self
            .send_in(ctx, &mut budget, method, move |c| {
                c.get_table(database, table)
            })
            .await;
        optional(reply)?
            .map(|(origin, r)| self.decode_table(&origin, method, db, name, r))
            .transpose()
    }

    fn decode_table(
        &self,
        origin: &ThriftServiceOrigin,
        method: Method,
        db: &str,
        name: &str,
        raw: rpc::Table,
    ) -> Result<Table> {
        self.check_catalog(origin, method, raw.cat_name.as_deref())?;
        let table = Table::try_from(raw).map_err(|e| Self::invalid(origin, method, e))?;
        if !table.database.eq_ignore_ascii_case(db) || !table.name.eq_ignore_ascii_case(name) {
            return Err(Self::invalid(
                origin,
                method,
                "HMS returned a different table",
            ));
        }
        Ok(table)
    }

    pub async fn fields(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
    ) -> Reply<Vec<Field>> {
        let (db, name) = (self.qualified(db), name.to_owned());
        let reply = self
            .send(ctx, Method::GetFields, move |c| c.get_fields(db, name))
            .await;
        Ok(optional(reply)?.map(|(_, items)| items.into_iter().map(Field::from).collect()))
    }

    /// None requests all names. Some sends ordered raw values to the HMS
    /// partial-spec method, including its empty-string wildcards.
    pub async fn partition_names(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
        values: Option<Vec<String>>,
    ) -> Reply<Vec<String>> {
        let (db, name) = (self.qualified(db), name.to_owned());
        let reply = match values {
            Some(parts) => {
                self.send(ctx, Method::GetPartitionNamesByValues, move |c| {
                    c.get_partition_names_ps(db, name, parts, -1)
                })
                .await
            }
            None => {
                self.send(ctx, Method::GetPartitionNames, move |c| {
                    c.get_partition_names(db, name, -1)
                })
                .await
            }
        };
        Ok(optional(reply)?.map(|(_, names)| names))
    }

    pub async fn partition(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
        values: &[String],
    ) -> Reply<Partition> {
        let method = Method::GetPartition;
        let (database, table, parts) = (self.qualified(db), name.to_owned(), values.to_vec());
        let reply = self
            .send(ctx, method, move |c| {
                c.get_partition(database, table, parts)
            })
            .await;
        let Some((origin, raw)) = optional(reply)? else {
            return Ok(None);
        };
        let partition = self.decode_partition(&origin, method, db, name, raw)?;
        if partition.values != values {
            return Err(Self::invalid(
                &origin,
                method,
                "HMS returned different partition values",
            ));
        }
        Ok(Some(partition))
    }

    fn decode_partition(
        &self,
        origin: &ThriftServiceOrigin,
        method: Method,
        db: &str,
        name: &str,
        raw: rpc::Partition,
    ) -> Result<Partition> {
        self.check_catalog(origin, method, raw.cat_name.as_deref())?;
        let partition = Partition::try_from(raw).map_err(|e| Self::invalid(origin, method, e))?;
        if !partition.database.eq_ignore_ascii_case(db)
            || !partition.table.eq_ignore_ascii_case(name)
        {
            return Err(Self::invalid(
                origin,
                method,
                "HMS returned a partition of a different table",
            ));
        }
        Ok(partition)
    }

    /// Outer None is a service-reported missing object. An absent matching
    /// response for a requested name is represented by an inner None.
    pub async fn partitions_by_names(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
        names: &[String],
    ) -> Reply<BTreeMap<String, Option<Partition>>> {
        let method = Method::GetPartitionsByNames;
        let requested = names
            .iter()
            .map(|name| {
                let values = partition_values(name).ok_or_else(|| {
                    MetastoreError::new(
                        None,
                        method,
                        ErrorKind::InvalidRequest,
                        "invalid Hive partition name",
                    )
                })?;
                Ok((name, values))
            })
            .collect::<Result<Vec<_>>>()?;
        let (database, table, raw) = (self.qualified(db), name.to_owned(), names.to_vec());
        let reply = self
            .send(ctx, method, move |c| {
                c.get_partitions_by_names(database, table, raw)
            })
            .await;
        let Some((origin, items)) = optional(reply)? else {
            return Ok(None);
        };
        let mut by_values = BTreeMap::new();
        for item in items {
            let partition = self.decode_partition(&origin, method, db, name, item)?;
            if by_values
                .insert(partition.values.clone(), partition)
                .is_some()
            {
                return Err(Self::invalid(
                    &origin,
                    method,
                    "HMS returned duplicate partition values",
                ));
            }
        }
        Ok(Some(
            requested
                .into_iter()
                .map(|(key, values)| (key.clone(), by_values.get(&values).cloned()))
                .collect(),
        ))
    }

    pub async fn table_statistics(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
        columns: Vec<String>,
    ) -> Reply<Statistics<ColumnStatistics>> {
        let method = Method::GetTableStatistics;
        let request = rpc::TableStatsRequest::new(
            db.to_owned(),
            name.to_owned(),
            columns,
            self.settings.catalog.clone(),
            Some("hive".to_owned()),
        );
        let reply = self
            .send(ctx, method, move |c| c.get_table_statistics_req(request))
            .await;
        optional(reply)?
            .map(|(origin, stats)| {
                Ok(Statistics {
                    data: statistics::columns(stats.table_stats)
                        .map_err(|e| Self::invalid(&origin, method, e))?,
                    compliant: stats.is_stats_compliant,
                })
            })
            .transpose()
    }

    pub async fn partition_statistics(
        &self,
        ctx: &ConnectorRequestContext,
        db: &str,
        name: &str,
        columns: Vec<String>,
        names: Vec<String>,
    ) -> Reply<Statistics<PartitionStatistics>> {
        let method = Method::GetPartitionStatistics;
        let request = rpc::PartitionsStatsRequest::new(
            db.to_owned(),
            name.to_owned(),
            columns,
            names,
            self.settings.catalog.clone(),
            Some("hive".to_owned()),
        );
        let reply = self
            .send(ctx, method, move |c| {
                c.get_partitions_statistics_req(request)
            })
            .await;
        optional(reply)?
            .map(|(origin, stats)| {
                Ok(Statistics {
                    data: stats
                        .part_stats
                        .into_iter()
                        .map(|(name, entries)| {
                            Ok((
                                name,
                                statistics::columns(entries)
                                    .map_err(|e| Self::invalid(&origin, method, e))?,
                            ))
                        })
                        .collect::<Result<_>>()?,
                    compliant: stats.is_stats_compliant,
                })
            })
            .transpose()
    }
}

fn optional<T>(reply: Result<T>) -> Reply<T> {
    match reply {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind == ErrorKind::Missing && e.method != Method::SetUgi => Ok(None),
        Err(e) => Err(e),
    }
}
