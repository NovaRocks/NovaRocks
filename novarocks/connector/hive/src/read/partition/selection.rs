// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0490 (docs/adr/ADR-0490-select-hive-partitions-for-each-logical-scan.md)
//! Keep planning names separate from partition details. Only a complete
//! selection can discharge a domain. A deferred source starts over at name 0.
use super::*;
use crate::properties::PartitionSettings;
use novarocks_connector_types::{
    ConnectorValue as Value, Domain, PartitionFilter, Range, TupleDomain, ValueSet,
};

type Domains = TupleDomain<String>;

type PartitionValues = BTreeMap<String, Option<Value>>;
type Tuple = (String, PartitionValues);

enum Source {
    Complete {
        tuples: Vec<Tuple>,
        enforced: Domains,
    },
    Deferred {
        names: Vec<String>,
        compact: Domains,
    },
}

pub(in crate::read) struct Prepared {
    pub(super) plan: Plan,
    pub(super) limit: usize,
    source: Source,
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
        let raw =
            partition_values(name).ok_or_else(|| bad_metadata("Malformed Hive partition name"))?;
        if raw.len() != self.keys.len() {
            return Err(bad_metadata("Wrong Hive partition key count"));
        }
        let mut values = BTreeMap::new();
        let mut keep = !domains.is_none();
        for (key, text) in self.keys.iter().zip(raw) {
            let PhysicalType::Partition(ty) = key.ty else {
                return Err(invalid());
            };
            let value = ty.candidate(&text)?;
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
        names: Vec<String>,
        effective: Domains,
        compact: Domains,
        filter: &PartitionFilter,
        eager: usize,
        stop: &FileCancellation,
    ) -> Result<Source, Error> {
        let mut tuples = Vec::new();
        for name in &names {
            stop.check()?;
            let Some(values) = self.matching(name, &effective)? else {
                continue;
            };
            if let Some(test) = &filter.predicate
                && !test(&values)?
            {
                continue;
            }
            if tuples.len() == eager {
                // First negotiation on this base table: no earlier enforcement.
                return Ok(Source::Deferred { names, compact });
            }
            tuples.push((name.clone(), values));
        }
        Ok(Source::Complete {
            tuples,
            enforced: effective,
        })
    }

    pub(in crate::read) async fn prepare(
        self,
        client: &Client,
        request: &ConnectorRequestContext,
        settings: PartitionSettings,
        filter: &PartitionFilter,
    ) -> Result<Prepared, Error> {
        let effective = filter.summary.transform_keys(|name| {
            self.keys
                .iter()
                .any(|key| &key.name == name)
                .then(|| name.clone())
        });
        let compact = simplify(&effective, settings.compact)?;
        let names = if compact.is_none() {
            Vec::new()
        } else {
            client
                .partition_names(
                    request,
                    &self.schema,
                    &self.table,
                    self.parts(&compact, settings.canonical),
                )
                .await
                .map_err(Error::from)?
                .ok_or_else(|| {
                    Error::new(
                        Kind::NotFound,
                        "Hive table disappeared while listing partitions",
                    )
                })?
        };
        let stop = FileCancellation::from_connector_request(request);
        let source = self.select_names(names, effective, compact, filter, settings.eager, &stop)?;
        Ok(Prepared {
            plan: self,
            source,
            limit: settings.scan,
        })
    }
}

impl Prepared {
    pub(super) fn names<'a>(
        &'a self,
        stop: &'a FileCancellation,
    ) -> Box<dyn Iterator<Item = Result<&'a str, Error>> + Send + 'a> {
        match &self.source {
            Source::Complete { tuples, .. } => {
                Box::new(tuples.iter().map(|(name, _)| Ok(name.as_str())))
            }
            Source::Deferred { names, compact } => Box::new(names.iter().filter_map(move |name| {
                stop.check()
                    .map_err(Error::from)
                    .and_then(|()| self.plan.matching(name, compact))
                    .transpose()
                    .map(|v| v.map(|_| name.as_str()))
            })),
        }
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
