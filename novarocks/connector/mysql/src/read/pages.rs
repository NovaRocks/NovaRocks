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

//! The stream owns the unfinished connection. No worker runs ahead of a poll.
#[cfg(test)]
mod tests;
use super::{Key, Runtime, Split, Table, invalid};
use crate::{MySql, Relation, Row, config::Config, decode, metadata::remote};
use futures::{Stream, StreamExt, future::BoxFuture, stream::BoxStream};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorRequestContext, ConnectorResourceClass,
    read_stack::{adapter::*, *},
};
use novarocks_connector_types::{CatalogHandle, ConnectorError as Error, LoginOverride};
use std::{
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll},
    time::Instant,
};

pub(crate) struct Factory {
    pub(crate) config: Arc<Config>,
    pub(crate) handle: CatalogHandle,
}
struct Provider {
    config: Arc<Config>,
    resources: ConnectorExecutionResources,
    login: Option<LoginOverride>,
}
impl TypedConnectorPageSourceProviderFactory<Runtime> for Factory {
    fn create_page_source_provider(
        &self,
        context: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<Runtime>>, Error> {
        Ok(Arc::new(Provider {
            config: self.config.clone(),
            resources,
            login: context.login_override(&self.handle).cloned(),
        }))
    }
}

impl TypedConnectorPageSourceProvider<Runtime> for Provider {
    fn create_page_stream(
        &self,
        _: &ConnectorSession,
        t: &Table,
        _: Option<&()>,
        split: &Split,
        _: u64,
        keys: &[Assignment<Key>],
        _: &Arc<dyn DynamicFilter<Key>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, Error> {
        if t.id != split.0 || t.keys().iter().ne(keys.iter().map(Assignment::column)) {
            return Err(invalid());
        }
        let columns = t.bound()?;
        let (mut sql, parameters) = if let Some(query) = &t.query {
            query.project(&t.columns)?
        } else if let Some(plan) = &t.plan {
            plan.query().finish()
        } else if t.columns.iter().any(|c| c.locator.is_some()) {
            key_scan(t).finish()
        } else {
            let query = Relation::<MySql>::table(
                &t.remote.0,
                &t.remote.1,
                columns
                    .iter()
                    .map(|c| {
                        c.mapping
                            .clone()
                            .field(c.original.name.clone(), c.original.nullable)
                    })
                    .collect(),
            )
            .query();
            (query.sql, query.parameters)
        };
        let native = t.query.clone();
        let mut parameters = parameters;
        if let Some(condition) = &split.1 {
            let (expr, values) = condition.sql().finish();
            sql = format!("SELECT t0.* FROM ({sql}) AS t0 WHERE {expr}");
            parameters.extend(values);
        }
        sql.push_str(&t.suffix);
        let config = self.config.clone();
        let resources = self.resources.clone();
        let login = self.login.clone();
        let turn = turn.clone();
        let counters = Arc::<Counters>::default();
        let observer = counters.clone();
        let stream = async_stream::try_stream! {
            resources.checkpoint()?;
            let reading=observer.reading();
            let (mut read,offset)=config.open_read(login.as_ref()).await?;
            if let Some(native)=&native{native.verify_labels(&mut read).await?;}
            drop(reading);
            let params=parameters.into_iter().map(crate::Bind::into_value).collect();
            let rows=read.rows(&sql,params,|header|if native.is_some(){crate::native::check_header(&columns,header)}else{decode::header::check(&columns,header)});
            let pages=pages(rows,&columns,offset,&resources,&turn,&observer);
            futures::pin_mut!(pages);
            while let Some(page)=pages.next().await {yield page?;}
        };
        Ok(Box::pin(Pages {
            stream: stream.boxed(),
            counters,
            metrics: PageSourceMetrics::default(),
        }))
    }
}

pub(super) fn key_scan(table: &Table) -> novarocks_relational::Sql<crate::Bind> {
    use crate::Dialect;
    use novarocks_relational::Sql;
    let fields = table.columns.iter().map(|column| {
        Sql::text(match &column.locator {
            Some(original) => format!("CAST({} AS BINARY)", MySql::quote(original)),
            None => MySql::quote(&column.name),
        })
    });
    Sql::select(
        fields,
        Sql::text(format!(
            "{}.{}",
            MySql::quote(&table.remote.0),
            MySql::quote(&table.remote.1),
        )),
    )
}

#[derive(Default)]
struct Counters {
    bytes: AtomicU64,
    retained: AtomicU64,
    read_nanos: AtomicU64,
    /// Set while the stream waits for the server.
    reading_since: Mutex<Option<Instant>>,
}

/// One wait for the server, across however many polls it takes.
struct Reading<'a>(&'a Counters);

impl Counters {
    fn reading(&self) -> Reading<'_> {
        *self.since() = Some(Instant::now());
        Reading(self)
    }

    fn since(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.reading_since.lock().expect("MySQL read clock")
    }

    /// Includes a wait still in progress, so a stream closed there keeps it.
    fn read_time_nanos(&self) -> u64 {
        let since = self.since();
        self.read_nanos
            .load(Relaxed)
            .saturating_add(since.map_or(0, nanos_since))
    }
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let mut since = self.0.since();
        if let Some(began) = since.take() {
            self.0.read_nanos.fetch_add(nanos_since(began), Relaxed);
        }
    }
}

fn nanos_since(began: Instant) -> u64 {
    u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn pages(
    rows: impl Stream<Item = Result<Row, crate::Failure>>,
    columns: &[crate::columns::BoundColumn],
    offset: crate::SessionOffset,
    resources: &ConnectorExecutionResources,
    turn: &ConnectorTurn,
    counters: &Counters,
) -> impl Stream<Item = Result<SourcePage, Error>> {
    async_stream::try_stream! {
        futures::pin_mut!(rows);
        let policy=ENGINE_OUTPUT_POLICY;
        let mut eof=false;
        while !eof {
            let mut batch=Vec::new();
            let mut memory=resources.try_reserve(ConnectorResourceClass::ReaderState,size_of::<Vec<Row>>() as u64)?;
            let mut bytes=0;
            while batch.len()<policy.max_rows.get() as usize && bytes<policy.soft_target_new_column_bytes {
                turn.cooperate().await;
                resources.checkpoint()?;
                let reading=counters.reading();
                let next=rows.next().await;
                drop(reading);
                let Some(row)=next else {eof=true;break};
                let row=row.map_err(remote)?;
                let payload=(0..row.len()).filter_map(|i|row.as_ref(i)).map(|v|v.bin_len()).sum::<u64>();
                let state=(size_of::<Row>()+row.len()*size_of::<Option<crate::Value>>()) as u64;
                memory.try_grow(state+payload)?;
                counters.retained.store(memory.bytes(),Relaxed);
                counters.bytes.fetch_add(payload,Relaxed);
                bytes+=payload.max(row.len() as u64);
                batch.push(row);
            }
            if batch.is_empty(){break}
            let page=decode::page(&batch,columns,offset,resources,bytes)?;
            drop(batch);
            drop(memory);
            counters.retained.store(0,Relaxed);
            yield page;
        }
    }
}

struct Pages {
    stream: BoxStream<'static, Result<SourcePage, Error>>,
    counters: Arc<Counters>,
    metrics: PageSourceMetrics,
}
impl Stream for Pages {
    type Item = Result<SourcePage, Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.stream.as_mut().poll_next(cx);
        self.metrics.completed_bytes = self.counters.bytes.load(Relaxed);
        if let Poll::Ready(Some(Ok(page))) = &next {
            self.metrics.completed_positions += page.position_count() as u64;
        }
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            self.stream = futures::stream::empty().boxed();
            self.counters.retained.store(0, Relaxed);
        }
        next
    }
}
impl ConnectorPageStream for Pages {
    fn metrics(&self) -> PageSourceMetrics {
        PageSourceMetrics {
            read_time_nanos: self.counters.read_time_nanos(),
            ..self.metrics
        }
    }
    fn memory_usage_bytes(&self) -> u64 {
        self.counters.retained.load(Relaxed)
    }
    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), Error>> {
        drop(self);
        Box::pin(async { Ok(()) })
    }
}
