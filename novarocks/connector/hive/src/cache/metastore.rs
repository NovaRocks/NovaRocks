// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_hive_metastore::Result as Reply;

fn keep_missing<T>(enabled: bool) -> impl Fn(&Option<T>) -> bool {
    move |value| enabled || value.is_some()
}

type Details = Option<BTreeMap<String, Option<Partition>>>;

impl Metastore {
    pub(super) async fn one<
        K: Hash + Eq + Clone + Send + 'static,
        V: Clone + Send + Sync + 'static,
        F: Future<Output = Reply<V>> + Send + 'static,
    >(
        &self,
        ctx: &Context,
        key: K,
        cache: fn(&Layer) -> &Cache<K, V>,
        keep: impl Fn(&V) -> bool + Send + 'static,
        load: impl FnOnce(Arc<Client>, Context, K) -> F + Send + 'static,
    ) -> Result<V> {
        ctx.check_active()?;
        if ctx.fresh_catalog_observation_required() {
            return Ok(load(self.client.clone(), ctx.clone(), key).await?);
        }
        let local = cache(&self.query(ctx)).slot(&key);
        if let Some(hit) = local.get() {
            return Ok(hit.clone());
        }
        let _reading = local.claim(ctx).await?;
        if let Some(hit) = local.get() {
            return Ok(hit.clone());
        }
        let shared = cache(&self.shared).slot(&key);
        let _loading = shared.claim(ctx).await?;
        let value = if let Some(hit) = shared.get() {
            let request = ctx.clone();
            self.refresh(cache, &key, &shared, move |client, key| async move {
                let value = load(client, request.clone(), key).await?;
                request.check_active()?;
                Ok(keep(&value).then_some(value))
            });
            hit.clone()
        } else {
            let value = load(self.client.clone(), ctx.clone(), key).await?;
            ctx.check_active()?;
            if keep(&value) {
                shared.publish(value.clone());
            }
            value
        };
        Ok(local.publish(value).clone())
    }
    pub(crate) async fn databases(&self, ctx: &Context) -> Result<Vec<String>> {
        self.one(
            ctx,
            (),
            |l| &l.databases,
            |_| true,
            |c, r, ()| async move { c.databases(&r).await },
        )
        .await
    }
    pub(crate) async fn database(&self, ctx: &Context, db: &str) -> Result<Option<Database>> {
        self.one(
            ctx,
            db.to_owned(),
            |l| &l.database,
            keep_missing(self.settings.missing),
            |c, r, k| async move { c.database(&r, &k).await },
        )
        .await
    }
    pub(crate) async fn tables(&self, ctx: &Context, db: &str) -> Result<Vec<TableSummary>> {
        self.one(
            ctx,
            db.to_owned(),
            |l| &l.tables,
            |_| true,
            |c, r, k| async move { c.tables(&r, &k).await },
        )
        .await
    }
    pub async fn table_names_by_filter(
        &self,
        ctx: &Context,
        db: &str,
        filter: &'static str,
    ) -> Result<Vec<String>> {
        self.one(
            ctx,
            (db.to_owned(), filter),
            |l| &l.searches,
            |_| true,
            |c, r, (db, f)| async move { c.table_names_by_filter(&r, &db, f).await },
        )
        .await
    }
    pub(crate) async fn table(&self, ctx: &Context, db: &str, name: &str) -> Result<Option<Table>> {
        self.one(
            ctx,
            Relation::new(db, name),
            |l| &l.table,
            keep_missing(self.settings.missing),
            |c, r, k| async move { c.table(&r, &k.0, &k.1).await },
        )
        .await
    }
    pub(crate) async fn partition_names(
        &self,
        ctx: &Context,
        db: &str,
        name: &str,
        columns: Vec<String>,
        domain: &TupleDomain<String>,
        parts: Option<Vec<String>>,
    ) -> Result<Option<Vec<String>>> {
        let key = Filter {
            table: Relation::new(db, name),
            columns,
            domain: domain.clone(),
            parts,
        };
        self.one(
            ctx,
            key,
            |l| &l.filters,
            Option::is_some,
            |c, r, k| async move { c.partition_names(&r, &k.table.0, &k.table.1, k.parts).await },
        )
        .await
    }

    pub async fn partition(
        &self,
        ctx: &Context,
        db: &str,
        name: &str,
        values: &[String],
    ) -> Result<Option<Partition>> {
        let key = PartitionKey {
            table: Relation::new(db, name),
            values: values.to_vec(),
            name: None,
        };
        self.one(
            ctx,
            key,
            |l| &l.partitions,
            keep_missing(self.settings.missing_partitions),
            |c, r, k| async move { c.partition(&r, &k.table.0, &k.table.1, &k.values).await },
        )
        .await
    }

    pub(crate) async fn partitions_by_names(
        &self,
        ctx: &Context,
        db: &str,
        name: &str,
        names: &[String],
    ) -> Result<Details> {
        self.read_partitions(ctx, Relation::new(db, name), names, |needed| async move {
            Ok(self
                .client
                .partitions_by_names(ctx, db, name, &needed)
                .await?)
        })
        .await
    }
    pub(super) async fn read_partitions<F: Future<Output = Result<Details>>>(
        &self,
        ctx: &Context,
        table: Relation,
        names: &[String],
        load: impl FnOnce(Vec<String>) -> F,
    ) -> Result<Details> {
        ctx.check_active()?;
        if ctx.fresh_catalog_observation_required() {
            return load(names.to_vec()).await;
        }

        let query = self.query(ctx);
        let mut result = BTreeMap::new();
        let mut pending = Vec::new();
        let mut needed = Vec::new();
        for name in names {
            let key = PartitionKey::named(&table, name)?;
            let local = query.partitions.slot(&key);
            if let Some(v) = local.get() {
                result.insert(name.clone(), v.clone());
                continue;
            }
            let shared = self.shared.partitions.slot(&key);
            if let Some(v) = shared.get() {
                result.insert(name.clone(), local.publish(v.clone()).clone());
            } else {
                needed.push(key.name.expect("Named partition"));
                pending.push((local, shared));
            }
        }
        if !needed.is_empty() {
            let Some(loaded) = load(needed.clone()).await? else {
                return Ok(None);
            };
            ctx.check_active()?;
            for (name, (local, shared)) in needed.into_iter().zip(pending) {
                let value = loaded
                    .get(&name)
                    .expect("HMS returns an entry per requested name")
                    .clone();
                if value.is_some() || self.settings.missing_partitions {
                    shared.publish(value.clone());
                }
                result.insert(name, local.publish(value).clone());
            }
        }
        Ok(Some(result))
    }
}
