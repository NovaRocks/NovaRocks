// SPDX-License-Identifier: Apache-2.0

//! Coverage belongs to the observed object, not to a particular scan. Each
//! caller receives just its own columns. Missing columns are not zeroes.
use super::*;
use entry::Slot;
use novarocks_hive_metastore::{Column, ColumnStatistics, PartitionStatistics, Statistics};

#[derive(Clone)]
struct Observation {
    value: Option<Column>,
    reported: bool,
    compliant: Option<bool>,
}
#[derive(Default)]
pub(super) struct Coverage(BTreeMap<String, Observation>);

type Holder = Arc<Slot<Mutex<Coverage>>>;

impl Coverage {
    fn collect(&mut self, holder: &Holder, wanted: &[String]) -> Vec<String> {
        let Some(values) = holder.get() else {
            return wanted.to_vec();
        };
        let cached = values.lock().expect("Hive column statistics");
        let mut missing = Vec::new();
        for column in wanted {
            if let Some(value) = cached.0.get(column) {
                self.0.insert(column.clone(), value.clone());
            } else {
                missing.push(column.clone())
            }
        }
        missing
    }
    fn record(
        columns: &[String],
        values: Option<&ColumnStatistics>,
        compliant: Option<bool>,
        missing: bool,
    ) -> Self {
        let mut result = Self::default();
        for name in columns {
            let value = values.and_then(|stats| stats.get(name)).cloned();
            if missing || value.is_some() {
                result.0.insert(
                    name.clone(),
                    Observation {
                        value,
                        reported: values.is_some(),
                        compliant,
                    },
                );
            }
        }
        result
    }
    fn merge(&self, holder: &Holder, missing: bool) {
        if self.0.is_empty() || (!missing && self.0.values().all(|value| value.value.is_none())) {
            return;
        }
        let mut cached = holder
            .publish(Mutex::default())
            .lock()
            .expect("Hive column statistics");
        for (name, value) in &self.0 {
            if missing || value.value.is_some() {
                cached
                    .0
                    .entry(name.clone())
                    .or_insert_with(|| value.clone());
            }
        }
    }
    fn project(self, compliant: &mut Option<bool>) -> Option<ColumnStatistics> {
        let mut reported = false;
        let mut result = BTreeMap::new();
        for (name, obs) in self.0 {
            // A combined response can certify compliance only if every
            // contributing HMS response certified it.
            *compliant = match (*compliant, obs.compliant) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            reported |= obs.reported;
            if let Some(value) = obs.value {
                result.insert(name, value);
            }
        }
        reported.then_some(result)
    }
}

struct Read {
    local: Holder,
    shared: Option<Holder>,
    observed: Coverage,
    missing: Vec<String>,
}
impl Read {
    fn prepare<K: Hash + Eq + Clone>(
        key: &K,
        columns: &[String],
        query: &Cache<K, Mutex<Coverage>>,
        shared: &Cache<K, Mutex<Coverage>>,
    ) -> Self {
        let local = query.slot(key);
        let mut observed = Coverage::default();
        let mut missing = observed.collect(&local, columns);
        let shared = if missing.is_empty() {
            None
        } else {
            let holder = shared.slot(key);
            missing = observed.collect(&holder, &missing);
            Some(holder)
        };
        Self {
            local,
            shared,
            observed,
            missing,
        }
    }
    fn add(
        &mut self,
        columns: &[String],
        values: Option<&ColumnStatistics>,
        compliant: Option<bool>,
        missing: bool,
    ) {
        let loaded = Coverage::record(columns, values, compliant, true);
        if let Some(holder) = &self.shared {
            loaded.merge(holder, missing);
        }
        for (name, value) in loaded.0 {
            self.observed.0.entry(name).or_insert(value);
        }
    }
    fn finish(self, compliant: &mut Option<bool>) -> Option<ColumnStatistics> {
        self.observed.merge(&self.local, true);
        self.observed.project(compliant)
    }
}
impl Metastore {
    pub async fn table_statistics(
        &self,
        ctx: &Context,
        db: &str,
        name: &str,
        columns: Vec<String>,
    ) -> Result<Option<Statistics<ColumnStatistics>>> {
        self.read_table_stats(ctx,Relation::new(db,name),columns,|c,r,t,columns|async move{
            Ok(c.table_statistics(&r,&t.0,&t.1,columns).await?)
        }).await
    }

    pub(super) async fn read_table_stats<F>(
        &self,
        ctx: &Context,
        table: Relation,
        columns: Vec<String>,
        load: impl Fn(Arc<Client>, Context, Relation, Vec<String>) -> F + Send + Clone + 'static,
    ) -> Result<Option<Statistics<ColumnStatistics>>>
    where
        F: Future<Output = Result<Option<Statistics<ColumnStatistics>>>> + Send + 'static,
    {
        ctx.check_active()?;
        if ctx.fresh_catalog_observation_required() || columns.is_empty() {
            return load(self.client.clone(), ctx.clone(), table, columns).await;
        }
        let mut read = Read::prepare(
            &table,
            &columns,
            &self.query(ctx).table_stats,
            &self.shared.table_stats,
        );
        let missing = self.settings.missing_stats;
        if let Some(slot) = &read.shared {
            let holder = slot.clone();
            let request = ctx.clone();
            let reload = load.clone();
            self.refresh(
                |c| &c.table_stats,
                &table,
                slot,
                move |c, t| async move {
                    let covered = holder
                        .get()
                        .expect("Refresh has a value")
                        .lock()
                        .expect("Hive table statistics")
                        .0
                        .keys()
                        .cloned()
                        .collect::<Vec<_>>();
                    let Some(stats) = reload(c, request.clone(), t, covered.clone()).await? else {
                        return Ok(None);
                    };
                    request.check_active()?;
                    let fresh =
                        Coverage::record(&covered, Some(&stats.data), stats.compliant, missing);
                    Ok((!fresh.0.is_empty()).then(|| Mutex::new(fresh)))
                },
            );
        }
        if !read.missing.is_empty() {
            let needed = std::mem::take(&mut read.missing);
            let Some(stats) = load(self.client.clone(), ctx.clone(), table, needed.clone()).await?
            else {
                return Ok(None);
            };
            ctx.check_active()?;
            read.add(&needed, Some(&stats.data), stats.compliant, missing);
        }
        let mut compliant = Some(true);
        let data = read
            .finish(&mut compliant)
            .expect("A table statistic reply has a column map");
        Ok(Some(Statistics { data, compliant }))
    }

    pub async fn partition_statistics(
        &self,
        ctx: &Context,
        db: &str,
        name: &str,
        columns: Vec<String>,
        names: Vec<String>,
    ) -> Result<Option<Statistics<PartitionStatistics>>> {
        self.read_partition_stats(ctx, Relation::new(db, name), &columns, &names, |wanted| {
            let columns = &columns;
            async move {
                Ok(self
                    .client
                    .partition_statistics(ctx, db, name, columns.clone(), wanted)
                    .await?)
            }
        })
        .await
    }
    pub(super) async fn read_partition_stats<F>(
        &self,
        ctx: &Context,
        table: Relation,
        columns: &[String],
        names: &[String],
        load: impl FnOnce(Vec<String>) -> F,
    ) -> Result<Option<Statistics<PartitionStatistics>>>
    where
        F: Future<Output = Result<Option<Statistics<PartitionStatistics>>>>,
    {
        ctx.check_active()?;
        if ctx.fresh_catalog_observation_required() || columns.is_empty() || names.is_empty() {
            return load(names.to_vec()).await;
        }
        let query = self.query(ctx);
        let mut reads = Vec::new();
        let mut wanted = Vec::new();
        for name in names {
            let key = PartitionKey::named(&table, name)?;
            let read = Read::prepare(
                &key,
                columns,
                &query.partition_stats,
                &self.shared.partition_stats,
            );
            if !read.missing.is_empty() {
                wanted.push(name.clone())
            }
            reads.push((name, read));
        }
        // HMS takes one column list for the entire batch. Preserve the
        // original order and omit partitions with complete coverage.
        if !wanted.is_empty() {
            let Some(stats) = load(wanted).await? else {
                return Ok(None);
            };
            ctx.check_active()?;
            for (name, read) in &mut reads {
                if !read.missing.is_empty() {
                    read.add(
                        columns,
                        stats.data.get(*name),
                        stats.compliant,
                        self.settings.missing_stats,
                    );
                }
            }
        }
        let mut data = BTreeMap::new();
        let mut compliant = Some(true);
        for (name, read) in reads {
            if let Some(values) = read.finish(&mut compliant) {
                data.insert(name.clone(), values);
            }
        }
        Ok(Some(Statistics { data, compliant }))
    }
}
