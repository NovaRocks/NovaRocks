// SPDX-License-Identifier: Apache-2.0

//! The projected source belongs to one prepared scan. Reopening its product
//! never reads a new clock, asks the HMS for partitions or copies the product.
mod date;
mod location;
mod values;

use super::*;
use crate::partition_name::escape;
use chrono::NaiveDateTime;
use location::Template;
use novarocks_connector_types::{ConnectorValue as Value, Domain, TupleDomain};
use values::{Iter, Values};

fn column_error(name: &str, detail: &str) -> Error {
    Error::invalid_column_property(format!(
        "Column projection for column '{name}' failed. {detail}"
    ))
}

pub(super) fn enabled(parameters: Option<&Parameters>) -> Option<&Parameters> {
    let p = parameters?;
    let yes = |key: &str| p.get(key).is_some_and(|s| s.eq_ignore_ascii_case("true"));
    (yes("projection.enabled") && !yes("trino.partition_projection.ignore")).then_some(p)
}

struct Axis {
    prefix: String,
    ty: KeyType,
    domain: Option<Domain>,
    values: Values,
}

impl Axis {
    fn iter<'a>(&'a self, stop: &'a FileCancellation) -> Iter<'a> {
        let domain = self.domain.as_ref();
        let mut input = self.values.iter(domain, stop);
        Box::new(std::iter::from_fn(move || {
            let mut advance = || -> Result<Option<String>, Error> {
                for item in input.by_ref() {
                    stop.check()?;
                    let raw = item?;
                    if let Some(d) = domain {
                        let value = match self.ty {
                            KeyType::String => Value::Varchar(raw.as_str().into()),
                            ty => ty.candidate(&raw)?.ok_or_else(invalid)?,
                        };
                        if !d.values().contains_value(&value)? {
                            continue;
                        }
                    }
                    return Ok(Some(format!("{}{}", self.prefix, escape(&raw))));
                }
                Ok(None)
            };
            advance().transpose()
        }))
    }
}

pub(super) struct Projection {
    axes: Vec<Axis>,
    template: Template,
    storage: Storage,
}

impl Projection {
    pub(super) fn bind(
        keys: &[FieldRead],
        attributes: &Parameters,
        storage: &Storage,
        compact: &TupleDomain<String>,
        now: NaiveDateTime,
    ) -> Result<Self, Error> {
        let axes = keys
            .iter()
            .map(|key| {
                let PhysicalType::Partition(ty) = key.ty else {
                    return Err(invalid());
                };
                let domain = compact.domain_for(&key.name);
                let values = Values::parse(key, attributes, domain, now)?;
                Ok(Axis {
                    prefix: format!("{}=", escape(&key.name)),
                    ty,
                    domain: domain.cloned(),
                    values,
                })
            })
            .collect::<Result<_, Error>>()?;
        let template = Template::bind(
            keys,
            storage.location.as_deref(),
            attributes.get("storage.location.template"),
        )?;
        Ok(Self {
            axes,
            template,
            storage: storage.clone(),
        })
    }

    pub(super) fn names<'a>(&'a self, stop: &'a FileCancellation) -> Iter<'a> {
        let mut product = Product {
            axes: &self.axes,
            stop,
            cursors: Vec::new(),
            parts: Vec::new(),
            done: false,
        };
        Box::new(std::iter::from_fn(move || product.advance().transpose()))
    }

    pub(super) fn partition(&self, plan: &Plan, name: &str) -> Result<Partition, Error> {
        let values = partition_values(name)
            .filter(|v| v.len() == self.axes.len())
            .ok_or_else(invalid)?;
        let mut storage = self.storage.clone();
        storage.location = Some(self.template.render(&self.axes, &values)?);
        Ok(Partition {
            catalog: None,
            database: plan.schema.clone(),
            table: plan.table.clone(),
            values,
            storage: Some(storage),
            parameters: Some(Parameters::new()),
            write_id: None,
        })
    }
}

/// Advance the last key first. Start each dimension once before emitting
/// anything so an empty late dimension never scans an earlier large range.
struct Product<'a> {
    axes: &'a [Axis],
    stop: &'a FileCancellation,
    cursors: Vec<Iter<'a>>,
    parts: Vec<String>,
    done: bool,
}

impl Product<'_> {
    fn advance(&mut self) -> Result<Option<String>, Error> {
        if self.done {
            return Ok(None);
        }
        self.stop.check()?;
        if self.cursors.is_empty() {
            for axis in self.axes {
                let mut cursor = axis.iter(self.stop);
                let Some(first) = cursor.next().transpose()? else {
                    self.done = true;
                    return Ok(None);
                };
                self.parts.push(first);
                self.cursors.push(cursor);
            }
            return Ok(Some(self.parts.join("/")));
        }
        for i in (0..self.axes.len()).rev() {
            if let Some(next) = self.cursors[i].next().transpose()? {
                self.parts[i] = next;
                for j in i + 1..self.axes.len() {
                    self.cursors[j] = self.axes[j].iter(self.stop);
                    self.parts[j] = self.cursors[j].next().ok_or_else(invalid)??;
                }
                return Ok(Some(self.parts.join("/")));
            }
        }
        self.done = true;
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
