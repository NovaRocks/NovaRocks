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

use std::collections::BTreeMap;

use novarocks_catalog_types::naming::{
    DEFAULT_CATALOG, TableIdentity, normalize_identifier, resolve_catalog_namespace_name,
};
use novarocks_connector_types::{CatalogName, ConnectorName, LocalConnectorBindingKey};
use novarocks_sql_parser::ast::{Ident, ObjectName};

use crate::planning::catalog::MetadataTableKind;

/// An observation of the selected catalog at the original statement's admission boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogQualification {
    Absent,
    Unavailable,
    Ready {
        connector: ConnectorName,
        binding: LocalConnectorBindingKey,
    },
}

/// The observations for catalog names actually encountered in the original statement.
/// A catalog reported absent or unavailable cannot be observed again by a saved view.
#[derive(Clone, Debug, Default)]
pub struct CatalogQualifications {
    deferred: std::collections::BTreeSet<CatalogName>,
    entries: BTreeMap<CatalogName, CatalogQualification>,
}

impl CatalogQualifications {
    /// The last catalog decides whether a quoted name is a metadata relation.
    pub fn defer_metadata(&mut self, name: CatalogName) {
        self.deferred.insert(name);
    }

    pub fn observation(
        &self,
        selected_catalog_name: &CatalogName,
    ) -> Option<&CatalogQualification> {
        self.entries.get(selected_catalog_name)
    }

    pub fn record(
        &mut self,
        selected_catalog_name: CatalogName,
        observation: CatalogQualification,
    ) -> Result<(), super::SqlCompileError> {
        use std::collections::btree_map::Entry;
        if let CatalogQualification::Ready { binding, .. } = &observation
            && binding.catalog_name != selected_catalog_name
        {
            return Err(super::SqlCompileError::InvalidRequest(
                "catalog qualification observed a different catalog".into(),
            ));
        }
        match self.entries.entry(selected_catalog_name) {
            Entry::Occupied(existing) if existing.get() != &observation => {
                Err(super::SqlCompileError::InvalidRequest(
                    "catalog qualification changed during one statement".into(),
                ))
            }
            Entry::Occupied(_) => Ok(()),
            Entry::Vacant(entry) => {
                entry.insert(observation);
                Ok(())
            }
        }
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<(), super::SqlCompileError> {
        self.deferred.extend(other.deferred.iter().cloned());
        for (selected_catalog_name, observation) in &other.entries {
            self.record(selected_catalog_name.clone(), observation.clone())?;
        }
        Ok(())
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = (&CatalogName, &CatalogQualification)> {
        self.entries.iter()
    }

    /// Only the quoted form in a catalog that can redirect may bypass
    /// ordinary identifier grammar. Preserve the suffix in the lookup key.
    pub(super) fn deferred_name(
        &self,
        name: &ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<TableIdentity> {
        let (namespace, instance, authored) = quoted_catalog(name, catalog, database)?;
        if !self.deferred.contains(&instance) {
            return None;
        }
        let (base, suffix) = authored.value.split_once('$')?;
        let table = normalize_identifier(base).ok()?;
        if !table.eq_ignore_ascii_case(base) || MetadataTableKind::parse(suffix).is_err() {
            return None;
        }
        Some(TableIdentity::new(
            &namespace.catalog,
            &namespace.namespace,
            &authored.value.to_ascii_lowercase(),
        ))
    }

    /// The caller owns complete-name CTE precedence.
    pub(super) fn classify<'a>(
        &self,
        name: &'a ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<QualifiedMetadata<'a, '_>> {
        let (namespace, selected_catalog_name, authored) = quoted_catalog(name, catalog, database)?;
        let CatalogQualification::Ready { connector, binding } =
            self.observation(&selected_catalog_name)?
        else {
            return None;
        };
        if connector.as_str() != "iceberg" || self.deferred.contains(&selected_catalog_name) {
            return None;
        }
        let (base, suffix) = authored.value.split_once('$')?;
        let kind = MetadataTableKind::parse(suffix).ok()?;
        let table = normalize_identifier(base).ok()?;
        if !table.eq_ignore_ascii_case(base) {
            return None;
        }
        Some(QualifiedMetadata {
            relation: TableIdentity::new(&namespace.catalog, &namespace.namespace, &table),
            kind,
            authored,
            binding,
        })
    }
}

pub(super) struct QualifiedMetadata<'a, 'q> {
    pub(super) relation: TableIdentity,
    pub(super) kind: MetadataTableKind,
    pub(super) authored: &'a Ident,
    pub(super) binding: &'q LocalConnectorBindingKey,
}

/// Find the catalog whose observation could qualify this authored table name.
/// This does not classify the relation or bypass the query's CTE scope.
pub fn quoted_metadata_catalog_candidate(
    name: &ObjectName,
    catalog: Option<&str>,
    database: &str,
) -> Option<CatalogName> {
    quoted_catalog(name, catalog, database)
        .map(|(_, selected_catalog_name, _)| selected_catalog_name)
}

/// Discover the selected catalog without interpreting the quoted relation suffix.
fn quoted_catalog<'a>(
    name: &'a ObjectName,
    catalog: Option<&str>,
    database: &str,
) -> Option<(
    novarocks_catalog_types::naming::CatalogNamespaceIdentity,
    CatalogName,
    &'a Ident,
)> {
    let (authored, prefix) = name.parts.split_last()?;
    if !authored.quoted || !authored.value.contains('$') {
        return None;
    }
    let scope = match prefix {
        [] => vec![database.to_owned()],
        [namespace] => vec![namespace.value.clone()],
        [catalog, namespace] => vec![catalog.value.clone(), namespace.value.clone()],
        _ => return None,
    };
    let namespace =
        resolve_catalog_namespace_name(&scope, Some(catalog.unwrap_or(DEFAULT_CATALOG))).ok()?;
    // The catalog resolver preserves the full decoded name. The namespace
    // resolver still accepts legacy quoting, so require its exact spelling here.
    if !namespace.namespace.eq_ignore_ascii_case(scope.last()?) {
        return None;
    }
    if namespace.catalog == DEFAULT_CATALOG
        || crate::system_table::is_system_table_name(&namespace.catalog, &namespace.namespace)
    {
        return None;
    }
    let selected_catalog_name = CatalogName::try_from_canonical(&namespace.catalog).ok()?;
    Some((namespace, selected_catalog_name, authored))
}

#[cfg(test)]
pub(crate) fn iceberg_metadata_qualifications_for_test(catalog: &str) -> CatalogQualifications {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let binding = novarocks_connector_types::LocalConnectorBinding::try_new(
        connector.clone(),
        catalog,
        [51; 16],
        "unit-test-binding",
    )
    .unwrap();
    let binding = binding.binding_key().clone();
    let mut qualifications = CatalogQualifications::default();
    qualifications
        .record(
            binding.catalog_name.clone(),
            CatalogQualification::Ready { connector, binding },
        )
        .unwrap();
    qualifications
}

#[cfg(test)]
pub(crate) fn resolve_quoted_iceberg_metadata_for_test(
    name: &ObjectName,
    current_catalog: Option<&str>,
    database: &str,
    connector: &dyn crate::catalog::IcebergMetadataTableProvider,
) -> Option<crate::catalog::QuotedMetadataTable> {
    let catalog = current_catalog.unwrap_or("ice");
    let qualifications = iceberg_metadata_qualifications_for_test(catalog);
    let found = qualifications.classify(name, Some(catalog), database)?;
    let resolved = connector.get_iceberg_metadata_table(
        Some(&found.relation.catalog),
        &found.relation.namespace,
        &found.relation.table,
        found.kind.connector_kind(),
    );
    Some(crate::catalog::QuotedMetadataTable {
        relation: found.relation,
        kind: found.kind,
        resolved,
    })
}
