// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0490 (docs/adr/ADR-0490-select-hive-partitions-for-each-logical-scan.md)
//! Keep planning names separate from partition details. Only a complete
//! selection can discharge a domain. A deferred source starts over at name 0.
use super::*;
use crate::properties::PartitionSettings;
use novarocks_connector_types::{
    ConnectorValue as Value, Domain, PartitionFilter, Range, TupleDomain, ValueSet,
};

pub(super) type Domains = TupleDomain<String>;

type PartitionValues = BTreeMap<String, Option<Value>>;
pub(in crate::read) type Tuple = (String, PartitionValues);

pub(super) enum Origin {
    Metastore(Vec<String>),
    Projected(Box<Projection>),
}

type Names<'a> = Box<dyn Iterator<Item = Result<String, Error>> + Send + 'a>;

impl Origin {
    fn names<'a>(&'a self, stop: &'a FileCancellation) -> Names<'a> {
        match self {
            Self::Metastore(names) => Box::new(names.iter().cloned().map(Ok)),
            Self::Projected(projection) => projection.names(stop),
        }
    }
}

enum Source {
    Complete {
        tuples: Vec<Tuple>,
        enforced: Domains,
    },
    Deferred {
        compact: Domains,
    },
}

pub(in crate::read) struct Prepared {
    pub(super) plan: Plan,
    pub(super) limit: usize,
    pub(super) origin: Origin,
    source: Source,
}

/// A metadata relation reads partition names, never their storage descriptors.
/// Retain the exact domain for the local pass even if the RPC used a span.
pub(in crate::read) struct MetadataPartitions {
    plan: Plan,
    origin: Origin,
    effective: Domains,
}

impl MetadataPartitions {
    pub(in crate::read) fn rows<'a>(
        &'a self,
        stop: &'a FileCancellation,
    ) -> impl Iterator<Item = Result<Vec<String>, Error>> + Send + 'a {
        self.origin.names(stop).filter_map(move |name| {
            let keep = |name: String| -> Result<Option<Vec<String>>, Error> {
                stop.check()?;
                let raw = decode(&name)?;
                Ok(self.plan.match_values(&raw, &self.effective)?.map(|_| raw))
            };
            name.and_then(keep).transpose()
        })
    }
}

fn decode(name: &str) -> Result<Vec<String>, Error> {
    partition_values(name).ok_or_else(|| bad_metadata("Malformed Hive partition name"))
}

fn simplify(domains: &Domains, threshold: usize) -> Result<Domains, Error> {
    let Some(input) = domains.domains() else {
        return Ok(Domains::none());
    };
    let mut output = BTreeMap::new();
    for (name, domain) in input {
        let ranges = domain.values().ranges();
        let domain = if ranges.len() > threshold {
            let ty = domain.value_type();
            let span = Range::try_new(
                ty,
                ranges[0].low().clone(),
                ranges[ranges.len() - 1].high().clone(),
            )?;
            Domain::new(ValueSet::of_ranges(ty, vec![span])?, domain.null_allowed())
        } else {
            domain.clone()
        };
        output.insert(name.clone(), domain);
    }
    Domains::with_column_domains(output)
}

fn spelling(domain: &Domain, canonical: bool) -> Option<String> {
    if domain.null_allowed() {
        return None;
    }
    let [range] = domain.values().ranges() else {
        return None;
    };
    match range.single_value()? {
        Value::Varchar(v) => Some(v.to_string()),
        Value::Integer(v) if canonical => Some(v.to_string()),
        Value::BigInt(v) if canonical => Some(v.to_string()),
        Value::Date(v) if canonical => {
            chrono::NaiveDate::from_epoch_days(*v).map(|date| date.to_string())
        }
        _ => None,
    }
}

impl Plan {
    fn parts(&self, domains: &Domains, canonical: bool) -> Option<Vec<String>> {
        (!domains.is_all()).then(|| {
            self.keys
                .iter()
                .map(|key| {
                    domains
                        .domain_for(&key.name)
                        .and_then(|domain| spelling(domain, canonical))
                        .unwrap_or_default()
                })
                .collect()
        })
    }

    pub(super) fn matching(
        &self,
        name: &str,
        domains: &Domains,
    ) -> Result<Option<PartitionValues>, Error> {
        self.match_values(&decode(name)?, domains)
    }

    fn match_values(
        &self,
        raw: &[String],
        domains: &Domains,
    ) -> Result<Option<PartitionValues>, Error> {
        if raw.len() != self.keys.len() {
            return Err(bad_metadata("Wrong Hive partition key count"));
        }
        let mut values = BTreeMap::new();
        let mut keep = !domains.is_none();
        for (key, text) in self.keys.iter().zip(raw) {
            let PhysicalType::Partition(ty) = key.ty else {
                return Err(invalid());
            };
            let value = ty.candidate(text)?;
            if let Some(domain) = domains.domain_for(&key.name) {
                keep &= match &value {
                    None => domain.null_allowed(),
                    Some(v) if domain.value_type() == v.value_type() => {
                        domain.values().contains_value(v)?
                    }
                    Some(_) => return Err(invalid()),
                };
            }
            values.insert(key.name.clone(), value);
        }
        Ok(keep.then_some(values))
    }

    fn select_names(
        &self,
        origin: &Origin,
        effective: Domains,
        compact: Domains,
        filter: &PartitionFilter,
        eager: usize,
        stop: &FileCancellation,
    ) -> Result<Source, Error> {
        let mut tuples = Vec::new();
        for name in origin.names(stop) {
            stop.check()?;
            let name = name?;
            let Some(values) = self.matching(&name, &effective)? else {
                continue;
            };
            if let Some(test) = &filter.predicate
                && !test(&values)?
            {
                continue;
            }
            if tuples.len() == eager {
                // First negotiation on this base table: no earlier enforcement.
                return Ok(Source::Deferred { compact });
            }
            tuples.push((name, values));
        }
        Ok(Source::Complete {
            tuples,
            enforced: effective,
        })
    }

    async fn origin(
        &self,
        client: &Metastore,
        request: &ConnectorRequestContext,
        settings: PartitionSettings,
        projection: Option<(&Parameters, &Storage)>,
        summary: &Domains,
    ) -> Result<(Origin, Domains, Domains), Error> {
        let effective = summary.transform_keys(|name| {
            self.keys
                .iter()
                .any(|key| &key.name == name)
                .then(|| name.clone())
        });
        let compact = simplify(&effective, settings.compact)?;
        let stop = FileCancellation::from_connector_request(request);
        stop.check()?;
        let origin = if compact.is_none() {
            Origin::Metastore(Vec::new())
        } else if let Some((attributes, storage)) = projection {
            Origin::Projected(Box::new(Projection::bind(
                &self.keys,
                attributes,
                storage,
                &compact,
                chrono::Utc::now().naive_utc(),
            )?))
        } else {
            Origin::Metastore(
                client
                    .partition_names(
                        request,
                        &self.schema,
                        &self.table,
                        self.keys.iter().map(|key| key.name.clone()).collect(),
                        &compact,
                        self.parts(&compact, settings.canonical),
                    )
                    .await?
                    .ok_or_else(|| {
                        Error::new(
                            Kind::NotFound,
                            "Hive table disappeared while listing partitions",
                        )
                    })?,
            )
        };
        Ok((origin, effective, compact))
    }

    pub(in crate::read) async fn metadata(
        self,
        client: &Metastore,
        request: &ConnectorRequestContext,
        settings: PartitionSettings,
        table: &novarocks_hive_metastore::Table,
        summary: &Domains,
    ) -> Result<MetadataPartitions, Error> {
        let projection = if settings.projection
            && let Some(properties) = projection::enabled(table.parameters.as_ref())
        {
            let storage = table
                .storage
                .as_ref()
                .ok_or_else(|| bad_metadata("Missing Hive table storage descriptor"))?;
            Some((properties, storage))
        } else {
            None
        };
        let (origin, effective, _) = self
            .origin(client, request, settings, projection, summary)
            .await?;
        Ok(MetadataPartitions {
            plan: self,
            origin,
            effective,
        })
    }

    pub(in crate::read) async fn prepare(
        self,
        client: &Metastore,
        request: &ConnectorRequestContext,
        settings: PartitionSettings,
        projection: Option<(&Parameters, &Storage)>,
        filter: &PartitionFilter,
    ) -> Result<Prepared, Error> {
        let stop = FileCancellation::from_connector_request(request);
        let (mut origin, effective, compact) = self
            .origin(client, request, settings, projection, &filter.summary)
            .await?;
        let source =
            self.select_names(&origin, effective, compact, filter, settings.eager, &stop)?;
        if matches!(source, Source::Complete { .. })
            && let Origin::Metastore(names) = &mut origin
        {
            *names = Vec::new();
        }
        Ok(Prepared {
            origin,
            plan: self,
            source,
            limit: settings.scan,
        })
    }
}

impl Prepared {
    pub(super) fn names<'a>(&'a self, stop: &'a FileCancellation) -> Names<'a> {
        match &self.source {
            Source::Complete { tuples, .. } => {
                Box::new(tuples.iter().map(|(name, _)| Ok(name.clone())))
            }
            Source::Deferred { compact } => {
                Box::new(self.origin.names(stop).filter_map(move |name| {
                    let keep = |name: String| -> Result<Option<String>, Error> {
                        stop.check()?;
                        Ok(self.plan.matching(&name, compact)?.map(|_| name))
                    };
                    name.and_then(keep).transpose()
                }))
            }
        }
    }

    pub(in crate::read) fn complete(&self) -> Option<(&[Tuple], bool)> {
        match &self.source {
            Source::Complete { tuples, .. } => {
                Some((tuples, matches!(self.origin, Origin::Projected(_))))
            }
            Source::Deferred { .. } => None,
        }
    }

    pub(in crate::read) fn discrete(
        &self,
        id: Id,
        columns: &[&Key],
        stop: &FileCancellation,
    ) -> Result<Option<novarocks_connector_types::relation::DiscretePredicates>, Error> {
        let Source::Complete { tuples, .. } = &self.source else {
            return Ok(None);
        };
        // Qualify the columns independently of the row count. Even an empty
        // selection supplies no evidence for a data column or a hidden field.
        let mut keys = Vec::with_capacity(columns.len());
        for column in columns {
            let Some(key) = self
                .plan
                .keys
                .iter()
                .find(|field| **column == Key(id, Some(field.ordinal)))
            else {
                return Ok(None);
            };
            keys.push(&key.name);
        }
        let mut rows = Vec::with_capacity(tuples.len());
        for (_, values) in tuples {
            stop.check()?;
            let Some(row) = keys
                .iter()
                .map(|key| values.get(*key).cloned())
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            rows.push(row);
        }
        Ok(Some(
            novarocks_connector_types::relation::DiscretePredicates { rows },
        ))
    }

    pub(in crate::read) fn validate(&self, id: Id, columns: &[&Key]) -> Result<(), Error> {
        if matches!(&self.source, Source::Complete { enforced, .. } if !enforced.is_all())
            || self
                .plan
                .keys
                .iter()
                .any(|k| columns.contains(&&Key(id, Some(k.ordinal))))
        {
            return Ok(());
        }
        let keys = self
            .plan
            .keys
            .iter()
            .map(|k| k.name.as_str())
            .collect::<Vec<_>>();
        Err(Error::partition_filter_required(
            &self.plan.schema,
            &self.plan.table,
            &keys,
        ))
    }

    /// Prove only the exact partition domains offered again by the winner.
    /// In particular a relaxed RPC offer is never a proof about the SQL IN.
    pub(in crate::read) fn enforced(&self, id: Id, constraint: &Constraint<Key>) -> bool {
        let Source::Complete { enforced, tuples } = &self.source else {
            return false;
        };
        if constraint.summary().is_none() {
            return tuples.is_empty();
        }
        constraint.summary().domains().is_some_and(|domains| {
            !domains.is_empty()
                && domains.iter().all(|(key, domain)| {
                    self.plan.keys.iter().any(|field| {
                        *key == Key(id, Some(field.ordinal))
                            && enforced.domain_for(&field.name) == Some(domain)
                    })
                })
        })
    }
}

#[cfg(test)]
mod tests;
