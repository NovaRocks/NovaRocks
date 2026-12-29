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

//! Completed source facts owned by one refresh Root. Pending work stays in its I/O gate.

use super::async_facts::PreparationError;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::read_stack::ConnectorPreparedSourceRead;
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorTableMetadata};
use novarocks_connector_types::ConnectorReadSourceSelection;
use novarocks_connector_types::{
    ConnectorExactSemanticRevision, ConnectorTableObjectId, LocalConnectorBindingKey,
};
use std::sync::{Arc, Mutex};

// The implicit main and explicit main can read different schemas at the same snapshot.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefreshSourceSchema {
    Current,
    Selected,
    StateSnapshot,
}

pub(crate) struct CapturedRefreshSource {
    schema: RefreshSourceSchema,
    pub(crate) choice: novarocks_sql::planning::catalog::SqlMvReadChoice,
    pub(crate) selected: ConnectorTableMetadata,
    pub(crate) table: TableIdentity,
    pub(crate) planning_pin: ConnectorControlPlanningPin,
    pub(crate) observed: ConnectorTableMetadata,
    pub(crate) held: Option<Arc<novarocks_catalog::query_catalog::relation::HeldTableObservation>>,
    pub(crate) object: ConnectorTableObjectId,
    pub(crate) observation: crate::domain::storage_observation::MvRefreshBaseObservation,
    pub(crate) snapshot: Option<i64>,
    pub(crate) revision: ConnectorExactSemanticRevision,
    receipts: Mutex<Vec<ConnectorPreparedSourceRead>>,
}
impl CapturedRefreshSource {
    pub(crate) fn new(
        schema: RefreshSourceSchema,
        table: TableIdentity,
        planning_pin: ConnectorControlPlanningPin,
        observed: ConnectorTableMetadata,
        observation: crate::domain::storage_observation::MvRefreshBaseObservation,
        snapshot: Option<i64>,
        revision: ConnectorExactSemanticRevision,
    ) -> Self {
        Self {
            schema,
            choice: novarocks_sql::planning::catalog::SqlMvReadChoice::Current,
            selected: observed.clone(),
            table,
            planning_pin,
            observed,
            held: None,
            object: observation.object_id().clone(),
            observation,
            snapshot,
            revision,
            receipts: Mutex::new(Vec::new()),
        }
    }
    pub(crate) fn connector_choice(
        &self,
    ) -> novarocks_connector_api::connector::ConnectorMvSourceChoice<'_> {
        crate::domain::view_read::connector_choice(&self.choice)
    }
    pub(crate) fn read_observation(&self) -> &ConnectorTableMetadata {
        self.held
            .as_ref()
            .map_or(&self.observed, |held| held.current())
    }
    pub(crate) async fn complete_history(
        &self,
        io: &super::io_gate::MvRefreshPreparationIo,
    ) -> Result<(), novarocks_sql::compiler::SqlCompileError> {
        let held = self.held.as_ref().ok_or_else(|| {
            novarocks_sql::compiler::SqlCompileError::Compilation(
                "MV source has no held observation".into(),
            )
        })?;
        let (_, bindings) = io.captured_sources().definition().ok_or_else(|| {
            novarocks_sql::compiler::SqlCompileError::Compilation(
                "MV definition was not retained".into(),
            )
        })?;
        crate::domain::persistence::mapping::complete_source(held, &bindings, Some(io)).await?;
        Ok(())
    }
    fn binding(&self) -> LocalConnectorBindingKey {
        LocalConnectorBindingKey {
            catalog_name: self
                .planning_pin
                .binding()
                .descriptor()
                .catalog_name
                .clone(),
            incarnation: self.planning_pin.binding().incarnation(),
        }
    }
    pub(crate) fn receipt(
        &self,
        from: Option<&ConnectorExactSemanticRevision>,
    ) -> Option<ConnectorPreparedSourceRead> {
        self.receipts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|v| {
                v.request().from_revision() == from && v.request().to_revision() == &self.revision
            })
            .cloned()
    }
    pub(crate) fn install(
        &self,
        value: ConnectorPreparedSourceRead,
    ) -> Result<(), PreparationError> {
        let request = value.request();
        request
            .observed_source_facts()
            .validate_owner(&self.binding())?;
        if &value.binding().catalog_binding() != self.planning_pin.binding().descriptor()
            || value.binding().catalog_handle() != self.planning_pin.binding().catalog_handle()?
            || request.uses_current_schema() != (self.schema == RefreshSourceSchema::Current)
            || request.exact_partition_slice().is_some()
            || Some(request.selection().to_snapshot_id()) != self.snapshot
            || request.object_id() != &self.object
            || request.to_revision() != &self.revision
            || request.observed_table() != &self.read_observation().table
        {
            return Err("prepared MV source differs from its original pin".into());
        }
        let mut receipts = self.receipts.lock().unwrap_or_else(|e| e.into_inner());
        if receipts.iter().any(|v| {
            v.request().from_revision() == request.from_revision()
                && v.request().to_revision() == request.to_revision()
        }) {
            return Err("prepared MV source was installed twice".into());
        }
        receipts.push(value);
        Ok(())
    }
    pub(crate) fn to_receipt(&self) -> Result<ConnectorPreparedSourceRead, PreparationError> {
        let receipts = self.receipts.lock().unwrap_or_else(|e| e.into_inner());
        let first = receipts
            .first()
            .ok_or("MV source has no completed preparation")?;
        // Installation admits only unsliced requests with the captured schema. Prefer the actual
        // window result; first/full preparation has only a snapshot receipt.
        Ok(receipts
            .iter()
            .find(|v| {
                matches!(
                    v.request().selection(),
                    ConnectorReadSourceSelection::ChangeWindow(_)
                )
            })
            .unwrap_or(first)
            .clone())
    }
    pub(crate) fn metadata(&self) -> Result<ConnectorTableMetadata, PreparationError> {
        Ok(self.to_receipt()?.to_metadata().clone())
    }
    pub(crate) fn sql_metadata(&self) -> Result<ConnectorTableMetadata, PreparationError> {
        if self.snapshot.is_some() {
            self.metadata()
        } else {
            Ok(self.observed.clone())
        }
    }
    pub(crate) fn receipts(&self) -> Vec<ConnectorPreparedSourceRead> {
        self.receipts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

pub(crate) struct RefreshPolicies {
    pub(crate) catalog: novarocks_sql::compiler::SqlCapturedCatalog,
    pub(crate) bindings: Option<Arc<crate::bindings::QueryTableBindingStore>>,
    pub(crate) sources: Vec<crate::persistence::codec::keyed::PolicySource>,
    pub(crate) freshness: crate::persistence::codec::keyed::PolicyFreshness,
    pub(crate) simple_scan: bool,
    pub(crate) physical_columns: bool,
    pub(crate) applied: bool,
}

/// No CPU source, pending future, resource grant or cross-attempt cache is stored here.
#[derive(Default)]
pub(crate) struct CapturedRefreshSources {
    definition: Mutex<
        Option<(
            novarocks_sql::compiler::SqlCapturedCatalog,
            Arc<crate::bindings::QueryTableBindingStore>,
        )>,
    >,
    append_scan: std::sync::atomic::AtomicBool,
    policies: Mutex<Option<Arc<RefreshPolicies>>>,
    views: std::sync::OnceLock<crate::bindings::FrozenStatementViews>,
    analyzed_fields: std::sync::OnceLock<
        std::collections::BTreeMap<
            u32,
            Vec<crate::persistence::runtime_bindings::MvPhysicalFieldFacts>,
        >,
    >,
    occurrences: Mutex<std::collections::BTreeMap<u32, Arc<CapturedRefreshSource>>>,
    sources: Mutex<Vec<Arc<CapturedRefreshSource>>>,
    aliases: Mutex<Vec<(TableIdentity, Arc<CapturedRefreshSource>)>>,
    direct_output_sources:
        std::sync::OnceLock<crate::domain::persistence::source_bindings::MvDirectOutputSources>,
    replacement_output_sources: std::sync::OnceLock<
        std::collections::BTreeMap<
            u32,
            crate::domain::persistence::source_bindings::MvDirectOutputSources,
        >,
    >,
}
impl CapturedRefreshSources {
    pub(crate) fn retain_definition(
        &self,
        catalog: novarocks_sql::compiler::SqlCapturedCatalog,
        bindings: Arc<crate::bindings::QueryTableBindingStore>,
    ) {
        *self.definition.lock().expect("MV definition capture") = Some((catalog, bindings));
    }

    pub(crate) fn definition(
        &self,
    ) -> Option<(
        novarocks_sql::compiler::SqlCapturedCatalog,
        Arc<crate::bindings::QueryTableBindingStore>,
    )> {
        self.definition
            .lock()
            .expect("MV definition capture")
            .clone()
    }

    pub(crate) fn enable_append_scan(&self) {
        self.append_scan
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn append_scan(&self) -> bool {
        self.append_scan.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn policies(&self) -> Option<Arc<RefreshPolicies>> {
        self.policies.lock().expect("MV policy capture").clone()
    }

    pub(super) fn replace_policies(&self, value: Option<RefreshPolicies>) {
        *self.policies.lock().expect("MV policy capture") = value.map(Arc::new);
    }

    pub(crate) fn execution_bindings(
        &self,
    ) -> Result<Arc<crate::bindings::QueryTableBindingStore>, String> {
        if let Some(bindings) = self
            .policies()
            .and_then(|policies| policies.bindings.clone())
        {
            return Ok(bindings);
        }
        crate::bindings::QueryTableBindingStore::try_new().map(Arc::new)
    }

    pub(crate) fn inherit_policies(
        &self,
        catalog: &mut novarocks_sql::compiler::SqlCapturedCatalog,
    ) -> Result<(), crate::domain::application::MvApplicationError> {
        if let Some(policies) = self.policies() {
            catalog
                .inherit_policies(&policies.catalog)
                .map_err(crate::domain::application::MvApplicationError::from_compile)?;
        }
        Ok(())
    }

    pub(crate) fn set_analyzed_fields(
        &self,
        binding: &crate::domain::persistence::source_bindings::MvObservedBinding,
    ) -> Result<(), PreparationError> {
        let fields = binding
            .document
            .occurrences
            .iter()
            .map(|occurrence| {
                let table = format!(
                    "{}.{}.{}",
                    occurrence.catalog_at_binding,
                    occurrence.namespace_at_binding,
                    occurrence.relation_at_binding
                );
                let schema = binding
                    .schemas
                    .get(&table)
                    .ok_or("MV analyzer lost its source schema")?;
                let root_ids = occurrence
                    .paths
                    .iter()
                    .filter_map(|path| path.nodes.first())
                    .map(|node| &node.field_id)
                    .collect::<std::collections::BTreeSet<_>>();
                let fields = schema
                    .fields()
                    .iter()
                    .filter(|field| root_ids.contains(&field.field_id))
                    .cloned()
                    .collect::<Vec<_>>();
                if fields.len() != root_ids.len() {
                    return Err("MV analyzed paths and original source schema differ");
                }
                Ok((occurrence.occurrence_id, fields))
            })
            .collect::<Result<_, &'static str>>()?;
        if let Some(sources) = &binding.replacement_output_sources {
            self.replacement_output_sources
                .set(sources.clone())
                .map_err(|_| "MV replacement output sources were already frozen")?;
        }
        self.analyzed_fields
            .set(fields)
            .map_err(|_| "MV analyzed source fields were already frozen".into())
    }

    pub(crate) fn replacement_output_sources(
        &self,
    ) -> Option<
        &std::collections::BTreeMap<
            u32,
            crate::domain::persistence::source_bindings::MvDirectOutputSources,
        >,
    > {
        self.replacement_output_sources.get()
    }

    pub(crate) fn analyzed_fields(
        &self,
    ) -> Option<
        &std::collections::BTreeMap<
            u32,
            Vec<crate::persistence::runtime_bindings::MvPhysicalFieldFacts>,
        >,
    > {
        self.analyzed_fields.get()
    }

    pub(crate) fn capture_views(
        &self,
        views: crate::bindings::FrozenStatementViews,
    ) -> Result<(), PreparationError> {
        self.views
            .set(views)
            .map_err(|_| "MV refresh views were already frozen".into())
    }

    pub(crate) fn views(&self) -> Option<&crate::bindings::FrozenStatementViews> {
        self.views.get()
    }
    pub(crate) fn set_direct_output_sources(
        &self,
        sources: crate::domain::persistence::source_bindings::MvDirectOutputSources,
    ) -> Result<(), PreparationError> {
        self.direct_output_sources
            .set(sources)
            .map_err(|_| "MV refresh lineage was already frozen".into())
    }
    pub(crate) fn direct_output_sources(
        &self,
    ) -> Option<&crate::domain::persistence::source_bindings::MvDirectOutputSources> {
        self.direct_output_sources.get()
    }
    pub(crate) fn occurrence(
        &self,
        id: u32,
    ) -> Result<Arc<CapturedRefreshSource>, PreparationError> {
        self.occurrences
            .lock()
            .expect("MV occurrences")
            .get(&id)
            .cloned()
            .ok_or_else(|| PreparationError::user(format!("Missing captured MV occurrence {id}")))
    }

    pub(super) fn install_occurrence(
        &self,
        id: u32,
        value: CapturedRefreshSource,
    ) -> Result<(), PreparationError> {
        let mut occurrences = self.occurrences.lock().expect("MV occurrences");
        let shared = occurrences
            .values()
            .find(|prior| prior.table == value.table && prior.choice == value.choice)
            .cloned();
        let capture = if let Some(prior) = shared {
            if prior.revision != value.revision || prior.binding() != value.binding() {
                return Err("One MV selection resolved to different source observations".into());
            }
            prior
        } else {
            let source = Arc::new(value);
            self.aliases
                .lock()
                .expect("MV aliases")
                .push((source.table.clone(), source.clone()));
            source
        };
        if occurrences.insert(id, capture).is_some() {
            return Err("MV occurrence was installed twice".into());
        }
        Ok(())
    }

    pub(crate) fn by_table(&self, table: &TableIdentity) -> Option<Arc<CapturedRefreshSource>> {
        self.aliases
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|(name, _)| name == table)
            .map(|(_, value)| value.clone())
    }
    pub(crate) fn bind_alias(
        &self,
        name: TableIdentity,
        source: Arc<CapturedRefreshSource>,
    ) -> Result<(), PreparationError> {
        let mut aliases = self.aliases.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, prior)) = aliases.iter().find(|(v, _)| v == &name) {
            if !Arc::ptr_eq(prior, &source) {
                return Err("MV source locator names two original captures".into());
            }
            return Ok(());
        }
        aliases.push((name, source));
        Ok(())
    }
    pub(crate) fn bindings(&self) -> Vec<(TableIdentity, Arc<CapturedRefreshSource>)> {
        self.aliases
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(crate) fn install(
        &self,
        value: CapturedRefreshSource,
    ) -> Result<Arc<CapturedRefreshSource>, PreparationError> {
        let mut sources = self.sources.lock().unwrap_or_else(|e| e.into_inner());
        if sources.iter().any(|v| {
            v.table == value.table || (v.binding() == value.binding() && v.object == value.object)
        }) {
            return Err("MV source pin was installed twice".into());
        }
        let value = Arc::new(value);
        sources.push(value.clone());
        drop(sources);
        self.bind_alias(value.table.clone(), value.clone())?;
        Ok(value)
    }
    pub(crate) fn require(
        &self,
        table: &TableIdentity,
    ) -> Result<Arc<CapturedRefreshSource>, PreparationError> {
        self.by_table(table).ok_or_else(|| {
            PreparationError::user(format!("MV source {} has no original capture", table.fqn()))
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_connector_api::connector::*;
    use novarocks_connector_types::{
        CatalogName, ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorTableIdentity,
        ConnectorTablePlanningFacts,
    };

    pub(in super::super) fn observed(
        planning_pin: ConnectorControlPlanningPin,
        snapshot: i64,
    ) -> CapturedRefreshSource {
        let context = novarocks_catalog::test_support::test_request_context();
        let identity = ConnectorTableIdentity {
            catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
            namespace: Arc::from("ns"),
            table: Arc::from("source"),
        };
        let object = ConnectorTableObjectId::try_new(Bytes::from_static(b"stable-object")).unwrap();
        let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            planning_pin.binding().descriptor().connector_name.clone(),
            &object,
            Some(snapshot),
        )
        .unwrap();
        let observation = crate::domain::storage_observation::MvRefreshBaseObservation::try_new(
            identity.clone(),
            object,
            Some(snapshot),
            &context,
        )
        .unwrap();
        let metadata = novarocks_catalog::test_support::schema::declared_test_metadata(
            ConnectorTableMetadataHeader {
                identity,
                planning_facts: ConnectorTablePlanningFacts::empty(),
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    planning_pin.binding().descriptor().catalog_name.clone(),
                    Bytes::from_static(b"frozen-observation"),
                )
                .unwrap(),
            },
            Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
            ])),
            vec![novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            )],
        );
        CapturedRefreshSource::new(
            RefreshSourceSchema::Current,
            TableIdentity {
                catalog: "ice".into(),
                namespace: "ns".into(),
                table: "source".into(),
            },
            planning_pin,
            metadata,
            observation,
            Some(snapshot),
            revision,
        )
    }
    pub(in super::super) fn planning_pin(epoch: u8) -> ConnectorControlPlanningPin {
        ConnectorControlPlanningPin::new(
            Arc::new(novarocks_catalog::test_support::test_control_binding_for(
                CatalogName::parse("ice").unwrap(),
                epoch,
            )),
            || {},
        )
    }

    #[test]
    fn an_observed_current_schema_cannot_substitute_for_a_completed_to_preparation() {
        let original = observed(planning_pin(7), 17);
        // The complete initial metadata is available, yet no Connector receipt
        // has certified the selected To schema or executable provenance.
        assert!(original.metadata().is_err());
        assert!(original.to_receipt().is_err());
        assert!(original.receipt(None).is_none());
    }

    #[test]
    fn occurrence_aliases_share_the_original_pin_but_other_roots_do_not() {
        let stock = CapturedRefreshSources::default();
        let first = stock.install(observed(planning_pin(7), 17)).unwrap();
        let alias = TableIdentity {
            catalog: "ice".into(),
            namespace: "ns".into(),
            table: "alias".into(),
        };
        stock.bind_alias(alias.clone(), first.clone()).unwrap();
        assert!(Arc::ptr_eq(&first, &stock.require(&alias).unwrap()));
        assert_eq!(stock.require(&alias).unwrap().snapshot, Some(17));
        // A second Current observation cannot replace facts already selected
        // inside this Root, even when its logical name still matches.
        assert!(stock.install(observed(planning_pin(7), 18)).is_err());
        assert_eq!(stock.require(&alias).unwrap().snapshot, Some(17));
        let same_facts_other_root = CapturedRefreshSources::default();
        let independent = same_facts_other_root
            .install(observed(first.planning_pin.clone(), 17))
            .unwrap();
        assert_eq!(first.binding(), independent.binding());
        assert_eq!(first.object, independent.object);
        assert_eq!(first.revision, independent.revision);
        assert!(!Arc::ptr_eq(&first, &independent));
        let other = CapturedRefreshSources::default();
        let second = other.install(observed(planning_pin(8), 18)).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert_ne!(
            first.planning_pin.binding().incarnation(),
            second.planning_pin.binding().incarnation()
        );
        assert_eq!(second.snapshot, Some(18));
    }
}
