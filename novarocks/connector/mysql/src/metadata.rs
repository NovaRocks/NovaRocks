// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Only the static principal shares the generation's raw cache across requests.
//! Query overrides keep remote facts in the original request scope.
//! Authorization and public type selection are applied after each lookup.
use crate::{
    Failure, Row, Value,
    columns::{BoundColumn, ColumnFacts},
    config::Config,
    names::MappingRules,
};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext, read_stack::ConnectorSession,
};
use novarocks_connector_types::{
    CatalogHandle, ConnectorControlRuntimeId, ConnectorError as Error, ConnectorErrorKind as Kind,
    LocalConnectorBindingKey,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    hash::Hash,
    ops::ControlFlow,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
type Result<T> = std::result::Result<T, Error>;
type Names = Arc<[String]>;
mod estimates;
type Definition = Arc<[ColumnFacts]>;
type Object = (String, String);

struct Cache<K, V> {
    entries: HashMap<K, (Instant, V)>,
    limit: usize,
}
impl<K: Eq + Hash + Clone, V: Clone> Cache<K, V> {
    fn new(limit: usize) -> Self {
        Self {
            entries: HashMap::new(),
            limit,
        }
    }
    fn get(&self, key: &K, ttl: Duration) -> Option<V> {
        self.entries
            .get(key)
            .filter(|(start, _)| start.elapsed() < ttl)
            .map(|(_, v)| v.clone())
    }
    fn insert(&mut self, key: K, value: V, ttl: Duration) {
        if ttl.is_zero() {
            return;
        }
        if self.entries.len() >= self.limit
            && !self.entries.contains_key(&key)
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, pair)| pair.0)
                .map(|(key, _)| key.clone())
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(key, (Instant::now(), value));
    }
}

#[derive(Default)]
struct Page(Mutex<HashMap<(ConnectorControlRuntimeId, Object), Option<Definition>>>);

struct RawCache {
    names: Cache<Option<String>, Names>,
    matching: Cache<Option<String>, Names>,
    definitions: Cache<Object, Option<Definition>>,
}
impl RawCache {
    fn new(limit: usize) -> Self {
        Self {
            names: Cache::new(limit),
            matching: Cache::new(limit),
            definitions: Cache::new(limit),
        }
    }
}
type SharedCache = Arc<Mutex<RawCache>>;

// One request scope has a single effective login per catalog runtime,
// including when SQL authorization enters a view under a different subject.
#[derive(Default)]
struct RequestCaches(Mutex<HashMap<ConnectorControlRuntimeId, SharedCache>>);

pub struct Catalog {
    pub(crate) handle: CatalogHandle,
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) runtime: ConnectorControlRuntimeId,
    pub(crate) config: Arc<Config>,
    cache: Mutex<SharedCache>,
}
impl Catalog {
    pub(crate) fn new(
        handle: CatalogHandle,
        key: LocalConnectorBindingKey,
        runtime: ConnectorControlRuntimeId,
        config: Arc<Config>,
    ) -> Self {
        let cache = Mutex::new(Arc::new(Mutex::new(RawCache::new(config.cache.capacity))));
        Self {
            handle,
            key,
            runtime,
            config,
            cache,
        }
    }
    fn cache_for(&self, context: &ConnectorRequestContext) -> SharedCache {
        if context.login_override(&self.handle).is_none() {
            return self.cache.lock().expect("metadata cache").clone();
        }
        let caches = context.request_scope_extension_or_insert_with(RequestCaches::default);
        caches
            .0
            .lock()
            .expect("request caches")
            .entry(self.runtime)
            .or_insert_with(|| Arc::new(Mutex::new(RawCache::new(self.config.cache.capacity))))
            .clone()
    }
    /// A mutation also changes what the static account may see next.
    /// Outstanding lookups can finish filling their original snapshot.
    pub(crate) fn invalidate(&self, context: &ConnectorRequestContext) {
        *self.cache.lock().expect("metadata cache") =
            Arc::new(Mutex::new(RawCache::new(self.config.cache.capacity)));
        if context.login_override(&self.handle).is_some() {
            context
                .request_scope_extension_or_insert_with(RequestCaches::default)
                .0
                .lock()
                .expect("request caches")
                .remove(&self.runtime);
        }
    }
    pub(crate) async fn operation<'a>(
        &'a self,
        context: &'a ConnectorRequestContext,
    ) -> Result<Lookup<'a>> {
        context.original_operation_control().check_active()?;
        let session = context.metadata_session(&self.key, self.runtime)?;
        let options = self
            .config
            .types
            .effective(session.as_ref())
            .map_err(|e| Error::new(Kind::InvalidRequest, e.to_string()))?;
        let rules = self.config.rules.snapshot().await.map_err(|_| {
            Error::new(
                Kind::InvalidRequest,
                "Could not load MySQL identifier rules",
            )
        })?;
        Ok(Lookup {
            catalog: self,
            context,
            session,
            options,
            rules,
            cache: self.cache_for(context),
        })
    }
}
pub(crate) struct Lookup<'a> {
    catalog: &'a Catalog,
    context: &'a ConnectorRequestContext,
    pub(crate) session: Option<ConnectorSession>,
    pub(crate) options: crate::config::TypeOptions,
    rules: Arc<MappingRules>,
    cache: SharedCache,
}
pub(crate) fn remote(error: Failure) -> Error {
    let kind = match &error {
        Failure::Rejected {
            code: 1044 | 1045 | 1142 | 1143 | 1227,
            ..
        } => Kind::PermissionDenied,
        Failure::Rejected {
            code: 1049 | 1146, ..
        } => Kind::NotFound,
        Failure::UnsupportedVersion => Kind::Unsupported,
        Failure::ParameterCount | Failure::PreparedResultSet | Failure::ChangedText => {
            Kind::InvalidRequest
        }
        Failure::UnexpectedResult => Kind::CorruptData,
        Failure::UnexpectedCommandResult => Kind::CorruptData,
        _ => Kind::Unavailable,
    };
    Error::new(kind, error.to_string())
}
fn invalid() -> Error {
    Error::new(Kind::CorruptData, "Invalid MySQL information schema row")
}
fn decode(row: &Row) -> Result<ColumnFacts> {
    macro_rules! get {
        ($i:literal) => {
            row.get_opt($i)
                .ok_or_else(invalid)?
                .map_err(|_| invalid())?
        };
    }
    let nullable: String = get!(11);
    let table_type: String = get!(14);
    Ok(ColumnFacts {
        aggregate: None,
        is_view: match table_type.as_str() {
            "VIEW" => true,
            "BASE TABLE" => false,
            _ => return Err(invalid()),
        },
        name: get!(1),
        ordinal: get!(2),
        kind: get!(3),
        declaration: get!(4),
        precision: get!(5),
        scale: get!(6),
        fractional: get!(7),
        characters: get!(8),
        bytes: get!(9),
        collation: get!(10),
        nullable: match nullable {
            ref v if v == "YES" => true,
            ref v if v == "NO" => false,
            _ => return Err(invalid()),
        },
        comment: get!(12),
        primary_key_ordinal: get!(13),
        locator: None,
    })
}

fn column_query(schema: &str, names: &[String]) -> (String, Vec<Value>) {
    let mut sql = String::from(
        "SELECT c.TABLE_NAME,c.COLUMN_NAME,c.ORDINAL_POSITION,c.DATA_TYPE,c.COLUMN_TYPE,\
         c.NUMERIC_PRECISION,c.NUMERIC_SCALE,c.DATETIME_PRECISION,c.CHARACTER_MAXIMUM_LENGTH,\
         c.CHARACTER_OCTET_LENGTH,c.COLLATION_NAME,c.IS_NULLABLE,c.COLUMN_COMMENT,\
         k.ORDINAL_POSITION,t.TABLE_TYPE FROM information_schema.COLUMNS c \
         JOIN information_schema.TABLES t USING (TABLE_SCHEMA,TABLE_NAME) \
         LEFT JOIN information_schema.KEY_COLUMN_USAGE k ON k.TABLE_SCHEMA=c.TABLE_SCHEMA \
         AND k.TABLE_NAME=c.TABLE_NAME AND k.COLUMN_NAME=c.COLUMN_NAME \
         AND k.CONSTRAINT_NAME='PRIMARY' \
         WHERE c.TABLE_SCHEMA = CAST(? AS BINARY) AND c.TABLE_NAME ",
    );
    let mut params = vec![Value::from(schema)];
    if names.len() == 1 {
        sql.push_str("= CAST(? AS BINARY)")
    } else {
        sql.push_str("IN (");
        sql.push_str(&vec!["CAST(? AS BINARY)"; names.len()].join(","));
        sql.push(')');
    }
    params.extend(names.iter().map(|s| Value::from(s.as_str())));
    sql.push_str(" ORDER BY c.TABLE_NAME,c.ORDINAL_POSITION");
    (sql, params)
}
impl Lookup<'_> {
    pub(crate) async fn open_read(&self) -> Result<crate::Read> {
        let login = self.context.login_override(&self.catalog.handle);
        let (connection, _) = self.catalog.config.open_read(login).await?;
        Ok(connection)
    }

    pub(crate) async fn query(
        &self,
        sql: &str,
        params: Vec<Value>,
        mut receive: impl FnMut(Row) -> Result<()> + Send,
    ) -> Result<()> {
        let config = &self.catalog.config;
        let sql = config
            .annotate(sql, self.session.as_ref())
            .map_err(|e| Error::new(Kind::InvalidRequest, e.to_string()))?;
        let control = self.context.original_operation_control();
        control.check_active()?;
        let run = async {
            let connection = self.open_read().await?;
            let mut failure = Ok(());
            connection
                .stream(&sql, params, |row| {
                    failure = receive(row);
                    std::future::ready(if failure.is_err() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    })
                })
                .await
                .map_err(remote)?;
            failure
        };
        self.observe(run).await
    }
    pub(crate) async fn observe<T>(&self, run: impl Future<Output = Result<T>>) -> Result<T> {
        let control = self.context.original_operation_control();
        let deadline = async {
            loop {
                let at = control.deadline();
                tokio::select! {
                  _=control.deadline_shortened_since(at)=>continue,
                  _=tokio::time::sleep_until(at.into())=>break,
                }
            }
        };
        tokio::select! {
         biased;
         _=self.context.stop().stopped()=>Err(Error::new(Kind::Cancelled,"MySQL metadata operation cancelled")),
         _=deadline=>Err(Error::new(Kind::DeadlineExceeded,"MySQL metadata deadline exceeded")),
         result=run=>result,
        }
    }
    async fn names(
        &self,
        schema: Option<&str>,
        matching: bool,
        required: Option<&str>,
    ) -> Result<Names> {
        let config = &self.catalog.config;
        let key = schema.map(str::to_owned);
        let ttl = if matching {
            config.names_ttl
        } else if schema.is_some() {
            config.cache.tables
        } else {
            config.cache.schemas
        };
        {
            let cache = self.cache.lock().expect("metadata cache");
            let map = if matching {
                &cache.matching
            } else {
                &cache.names
            };
            // A newly created object can be absent from a warm name map.
            if let Some(names) = map.get(&key, ttl)
                && required.is_none_or(|wanted| {
                    names
                        .iter()
                        .any(|name| self.rules.public(schema, name) == wanted)
                })
            {
                return Ok(names);
            }
        }
        let (sql, params) = match schema {
            None => (
                "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA",
                vec![],
            ),
            Some(schema) => (
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = CAST(? AS BINARY) AND TABLE_TYPE IN ('BASE TABLE','VIEW')",
                vec![Value::from(schema)],
            ),
        };
        let mut names = Vec::new();
        self.query(sql, params, |row| {
            let name: String = row.get_opt(0).ok_or_else(invalid)?.map_err(|_| invalid())?;
            if schema.is_some() || !internal(&name) {
                names.push(name);
            }
            Ok(())
        })
        .await?;
        let names: Names = names.into();
        let mut cache = self.cache.lock().expect("metadata cache");
        let map = if matching {
            &mut cache.matching
        } else {
            &mut cache.names
        };
        map.insert(key, names.clone(), ttl);
        Ok(names)
    }
    pub(crate) async fn list(&self, schema: Option<&str>) -> Result<BTreeSet<String>> {
        Ok(self
            .names(schema, false, None)
            .await?
            .iter()
            .map(|name| self.rules.public(schema, name))
            .collect())
    }
    pub(crate) async fn resolve(&self, schema: Option<&str>, name: &str) -> Result<String> {
        if schema.is_none() && internal(name) {
            return Err(missing());
        }
        if !self.catalog.config.case_insensitive {
            return Ok(name.to_owned());
        }
        let names = self.names(schema, true, Some(name)).await?;
        let mut matches = names
            .iter()
            .filter(|s| self.rules.public(schema, s) == name);
        let result = matches.next().ok_or_else(missing)?;
        if matches.next().is_some() {
            return Err(Error::new(
                Kind::InvalidRequest,
                format!("Ambiguous MySQL identifier: {name}"),
            ));
        }
        Ok(result.clone())
    }
    /// A CREATE or RENAME target may have an explicit rule but no existing row.
    pub(crate) async fn destination(&self, schema: Option<&str>, name: &str) -> Result<String> {
        match self.resolve(schema, name).await {
            Err(error)
                if error.kind() == Kind::NotFound
                    && self.catalog.config.case_insensitive
                    && (schema.is_some() || !internal(name)) =>
            {
                let remote = self.rules.remote(schema, name);
                if self.rules.public(schema, &remote) != name
                    || schema.is_none() && internal(&remote)
                {
                    return Err(Error::new(
                        Kind::InvalidRequest,
                        "MySQL name is reserved by an identifier mapping",
                    ));
                }
                Ok(remote)
            }
            result => result,
        }
    }

    pub(crate) async fn schema_exists(&self, name: &str) -> Result<bool> {
        if internal(name) {
            return Ok(false);
        }
        if self.catalog.config.case_insensitive {
            return match self.resolve(None, name).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == Kind::NotFound => Ok(false),
                Err(e) => Err(e),
            };
        }
        let mut exists = false;
        self.query(
            "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = CAST(? AS BINARY)",
            vec![Value::from(name)],
            |_| {
                exists = true;
                Ok(())
            },
        )
        .await?;
        Ok(exists)
    }
    pub(crate) async fn object(&self, schema: &str, table: &str) -> Result<Object> {
        let schema = self.resolve(None, schema).await?;
        let table = self.resolve(Some(&schema), table).await?;
        Ok((schema, table))
    }
    async fn load(&self, schema: &str, tables: &[String]) -> Result<BTreeMap<String, Definition>> {
        let mut rows: BTreeMap<String, Vec<ColumnFacts>> = BTreeMap::new();
        let (sql, params) = column_query(schema, tables);
        self.query(&sql, params, |row| {
            let name: String = row.get_opt(0).ok_or_else(invalid)?.map_err(|_| invalid())?;
            rows.entry(name).or_default().push(decode(&row)?);
            Ok(())
        })
        .await?;
        let ttl = self.catalog.config.cache.definitions;
        let mut result = BTreeMap::new();
        let mut cache = self.cache.lock().expect("metadata cache");
        for (name, columns) in rows {
            let columns: Definition = columns.into();
            cache.definitions.insert(
                (schema.to_owned(), name.clone()),
                Some(columns.clone()),
                ttl,
            );
            result.insert(name, columns);
        }
        Ok(result)
    }
    pub(crate) async fn prefetch(&self, schema: &str, tables: &[String]) -> Result<()> {
        let schema = self.resolve(None, schema).await?;
        let mut pending = Vec::new();
        let mut page = HashMap::new();
        for name in tables {
            let table = self.resolve(Some(&schema), name).await?;
            let object = (schema.clone(), table.clone());
            let cached = self
                .cache
                .lock()
                .expect("metadata cache")
                .definitions
                .get(&object, self.catalog.config.cache.definitions);
            if let Some(found) = cached {
                page.insert((self.catalog.runtime, object), found);
            } else {
                pending.push(table)
            }
        }
        if !pending.is_empty() {
            let mut loaded = self.load(&schema, &pending).await?;
            for table in pending {
                let found = loaded.remove(&table);
                page.insert((self.catalog.runtime, (schema.clone(), table)), found);
            }
        }
        let current = self
            .context
            .request_scope_extension_or_insert_with(Page::default);
        let mut slot = current.0.lock().expect("metadata page");
        slot.retain(|(runtime, _), _| *runtime != self.catalog.runtime);
        slot.extend(page);
        Ok(())
    }
    pub(crate) async fn definition(&self, object: &Object) -> Result<Definition> {
        let page = self
            .context
            .request_scope_extension_or_insert_with(Page::default);
        if let Some(found) = page
            .0
            .lock()
            .expect("metadata page")
            .remove(&(self.catalog.runtime, object.clone()))
        {
            return found.ok_or_else(missing);
        }
        let policy = self.catalog.config.cache;
        if let Some(found) = self
            .cache
            .lock()
            .expect("metadata cache")
            .definitions
            .get(object, policy.definitions)
        {
            return found.ok_or_else(missing);
        }
        let (schema, table) = object;
        let found = self
            .load(schema, std::slice::from_ref(table))
            .await?
            .remove(table);
        if found.is_none() && policy.missing {
            self.cache
                .lock()
                .expect("metadata cache")
                .definitions
                .insert(object.clone(), None, policy.definitions);
        }
        found.ok_or_else(missing)
    }
    pub(crate) fn bind(&self, raw: &[ColumnFacts]) -> Result<Vec<BoundColumn>> {
        let config = &self.catalog.config;
        let columns = raw
            .iter()
            .filter_map(|c| {
                c.bind(self.options, &config.forced, config.zero_to_null)
                    .transpose()
            })
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(|e| Error::new(Kind::CorruptData, e.to_string()))?;
        if columns.is_empty() {
            return Err(Error::new(
                Kind::Unsupported,
                "Table has no supported columns",
            ));
        }
        Ok(columns)
    }
}
#[cfg(test)]
mod tests;
fn internal(name: &str) -> bool {
    ["information_schema", "mysql", "sys"]
        .iter()
        .any(|v| v.eq_ignore_ascii_case(name))
}
pub(crate) fn missing() -> Error {
    Error::new(Kind::NotFound, "MySQL table or schema does not exist")
}
