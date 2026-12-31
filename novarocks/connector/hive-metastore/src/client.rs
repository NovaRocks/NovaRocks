// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0481 (docs/adr/ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)
use crate::namespace::{database, partition_values};
use crate::response::{Database, Field, Partition, Table, TableSummary};
use crate::statistics::{self, ColumnStatistics, PartitionStatistics, Statistics};
use crate::wire::generated as rpc;
use crate::{ErrorKind, MetastoreError, Method, Result, transport};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_resource_api::ThriftServiceOrigin;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

/// One installed HMS endpoint and namespace. Only the fixed service identity
/// is sent at connection setup. No state is shared with another installation.
pub struct Client {
    address: String,
    endpoint: ThriftServiceOrigin,
    catalog: Option<String>,
    user: Option<String>,
    legacy_table: AtomicBool,
}

type Reply<T> = Result<Option<T>>;

impl Client {
    /// Address is the selected host:port, including brackets for IPv6.
    pub fn new(
        address: &str,
        catalog: Option<String>,
        user: Option<String>,
    ) -> std::result::Result<Self, &'static str> {
        let endpoint = ThriftServiceOrigin::from_selected_address(address)
            .map_err(|_| "invalid HMS service address")?;
        if catalog
            .as_deref()
            .is_some_and(|name| name.is_empty() || name.contains('#'))
        {
            return Err("invalid HMS catalog name");
        }
        Ok(Self {
            address: address.to_owned(),
            endpoint,
            catalog,
            user: user.filter(|name| !name.is_empty()),
            legacy_table: AtomicBool::new(false),
        })
    }

    pub fn endpoint(&self) -> &ThriftServiceOrigin {
        &self.endpoint
    }

    fn invalid(&self, method: Method, reason: &'static str) -> MetastoreError {
        MetastoreError::new(&self.endpoint, method, ErrorKind::InvalidResponse, reason)
    }

    fn qualified(&self, db: &str) -> String {
        database(self.catalog.as_deref(), Some(db))
    }

    fn check_catalog(&self, method: Method, actual: Option<&str>) -> Result<()> {
        if let Some(selected) = self.catalog.as_deref()
            && !actual.is_some_and(|name| selected.eq_ignore_ascii_case(name))
        {
            return Err(self.invalid(method, "HMS returned a different or absent catalog"));
        }
        Ok(())
    }

    async fn send<T: Send + 'static>(
        &self,
        ctx: &ConnectorRequestContext,
        method: Method,
        call: impl FnOnce(&mut dyn rpc::TMetastoreSyncClient) -> thrift::Result<T> + Send + 'static,
    ) -> Result<T> {
        transport::send(
            ctx,
            &self.endpoint,
            &self.address,
            self.user.clone(),
            method,
            call,
        )
        .await
    }

    pub async fn databases(&self, ctx: &ConnectorRequestContext) -> Result<Vec<String>> {
        if let Some(name) = self.catalog.as_deref() {
            let pattern = database(Some(name), None);
            self.send(ctx, Method::GetDatabases, move |c| c.get_databases(pattern))
                .await
        } else {
            self.send(ctx, Method::GetAllDatabases, |c| c.get_all_databases())
                .await
        }
    }

    pub async fn database(&self, ctx: &ConnectorRequestContext, db: &str) -> Reply<Database> {
        let method = Method::GetDatabase;
        let name = self.qualified(db);
        let Some(data) = optional(self.send(ctx, method, move |c| c.get_database(name)).await)?
        else {
            return Ok(None);
        };
        self.check_catalog(method, data.catalog_name.as_deref())?;
        let database = Database::try_from(data).map_err(|e| self.invalid(method, e))?;
        if !database.name.eq_ignore_ascii_case(db) {
            return Err(self.invalid(method, "HMS returned a different database"));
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
        let tables = self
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
                    self.check_catalog(method, table.cat_name.as_deref())?;
                }
                Ok(TableSummary::from(table))
            })
            .collect()
    }

    pub async fn table(&self, ctx: &ConnectorRequestContext, db: &str, name: &str) -> Reply<Table> {
        if !self.legacy_table.load(Ordering::Relaxed) {
            let method = Method::GetTableRequest;
            let request = rpc::GetTableRequest::new(
                db.to_owned(),
                name.to_owned(),
                rpc::ClientCapabilities::new(vec![rpc::ClientCapability::INSERT_ONLY_TABLES]),
                self.catalog.clone(),
            );
            let reply = self
                .send(ctx, method, move |c| c.get_table_req(request))
                .await;
            match optional(reply) {
                Err(e) if e.method == method && e.kind == ErrorKind::UnknownMethod => {
                    self.legacy_table.store(true, Ordering::Relaxed);
                }
                other => {
                    return other?
                        .map(|r| self.decode_table(method, db, name, r.table))
                        .transpose();
                }
            }
        }
        let method = Method::GetTable;
        let (database, table) = (self.qualified(db), name.to_owned());
        let reply = self
            .send(ctx, method, move |c| c.get_table(database, table))
            .await;
        optional(reply)?
            .map(|r| self.decode_table(method, db, name, r))
            .transpose()
    }

    fn decode_table(&self, method: Method, db: &str, name: &str, raw: rpc::Table) -> Result<Table> {
        self.check_catalog(method, raw.cat_name.as_deref())?;
        let table = Table::try_from(raw).map_err(|e| self.invalid(method, e))?;
        if !table.database.eq_ignore_ascii_case(db) || !table.name.eq_ignore_ascii_case(name) {
            return Err(self.invalid(method, "HMS returned a different table"));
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
        Ok(optional(reply)?.map(|items| items.into_iter().map(Field::from).collect()))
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
        optional(reply)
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
        let Some(raw) = optional(reply)? else {
            return Ok(None);
        };
        let partition = self.decode_partition(method, db, name, raw)?;
        if partition.values != values {
            return Err(self.invalid(method, "HMS returned different partition values"));
        }
        Ok(Some(partition))
    }

    fn decode_partition(
        &self,
        method: Method,
        db: &str,
        name: &str,
        raw: rpc::Partition,
    ) -> Result<Partition> {
        self.check_catalog(method, raw.cat_name.as_deref())?;
        let partition = Partition::try_from(raw).map_err(|e| self.invalid(method, e))?;
        if !partition.database.eq_ignore_ascii_case(db)
            || !partition.table.eq_ignore_ascii_case(name)
        {
            return Err(self.invalid(method, "HMS returned a partition of a different table"));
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
                        &self.endpoint,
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
        let Some(items) = optional(reply)? else {
            return Ok(None);
        };
        let mut by_values = BTreeMap::new();
        for item in items {
            let partition = self.decode_partition(method, db, name, item)?;
            if by_values
                .insert(partition.values.clone(), partition)
                .is_some()
            {
                return Err(self.invalid(method, "HMS returned duplicate partition values"));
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
            self.catalog.clone(),
            Some("hive".to_owned()),
        );
        let reply = self
            .send(ctx, method, move |c| c.get_table_statistics_req(request))
            .await;
        optional(reply)?
            .map(|stats| {
                Ok(Statistics {
                    data: statistics::columns(stats.table_stats)
                        .map_err(|e| self.invalid(method, e))?,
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
            self.catalog.clone(),
            Some("hive".to_owned()),
        );
        let reply = self
            .send(ctx, method, move |c| {
                c.get_partitions_statistics_req(request)
            })
            .await;
        optional(reply)?
            .map(|stats| {
                Ok(Statistics {
                    data: stats
                        .part_stats
                        .into_iter()
                        .map(|(name, entries)| {
                            Ok((
                                name,
                                statistics::columns(entries)
                                    .map_err(|e| self.invalid(method, e))?,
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
