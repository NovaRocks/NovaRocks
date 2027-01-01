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

//! Bind the original metadata observation to a request-scoped split manager.
use crate::{
    access::Installation,
    catalog::{Catalog, view::Binding},
    domain::{PaimonColumn as Key, PaimonReadView as Table, PaimonSplit as Split},
    read_layout::{COUNT, count, unsupported},
    recipe::invalid,
};
use arrow::datatypes::{DataType, Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{
    ConnectorAttemptContext, ConnectorMetadataMaintenanceIoGeometry, ConnectorPlanningContext,
    ConnectorRequestContext,
    read_stack::{adapter::*, *},
};
use novarocks_connector_types::{
    ConnectorError as Error, ConnectorPinnedFileSet, ConnectorReadArtifactCoverage,
    ConnectorReadBinding, ConnectorReadChangeWindow, ConnectorReadDistribution,
    ConnectorReadExecutionSchema, ConnectorReadInputVersion, ConnectorReadProperties,
    ConnectorReadRelationVersion, ConnectorReadStaticFacts, ConnectorSourceSchemaFacts,
    ConnectorSourceSchemaShape, Constraint, PureConnectorCompileError,
};

use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone)]
pub(crate) struct Runtime {
    pub(crate) binding: ConnectorReadBinding,
    pub(crate) catalog: Option<Arc<Catalog>>,
    pub(crate) request: Option<ConnectorRequestContext>,
}

impl Runtime {
    fn install(&self) -> Result<&Arc<Installation>, Error> {
        self.catalog
            .as_ref()
            .and_then(|c| c.installation.as_ref())
            .ok_or_else(invalid)
    }
    fn adapter(&self, request: ConnectorRequestContext) -> Arc<ReadRuntimeAdapter<Self>> {
        Arc::new(ReadRuntimeAdapter::new(Arc::new(Self {
            request: Some(request),
            ..self.clone()
        })))
    }
}

impl Table {
    pub(crate) fn facts(&self) -> Result<ConnectorReadStaticFacts<Key>, Error> {
        let mut version = Sha256::new();
        version.update(self.recipe.generation);
        version.update(self.recipe.origin);
        version.update(self.schema_id().to_be_bytes());
        version.update(self.snapshot_id().unwrap_or(0).to_be_bytes());
        ConnectorReadStaticFacts::try_new(
            ConnectorReadInputVersion::try_new(version.finalize().to_vec())?,
            self.id,
            ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![])?,
            ConnectorReadArtifactCoverage::NoArtifactInputs,
            vec![],
        )
    }
    pub(crate) fn schema(
        &self,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<Error>> {
        let keys = self.keys()?;
        let mut fields = creation.reserve(keys.len())?;
        let mut types = creation.reserve(keys.len())?;
        for key in keys {
            if key.name() == COUNT {
                fields.push(creation.arc(Field::new(COUNT, DataType::Int32, false))?);
                types.push(novarocks_scalar_types::FunctionValueType::new(
                    DataType::Int32,
                    false,
                ));
            } else {
                let f = &self.recipe.schema.fields()[key.output_ordinal() as usize];
                let (arrow, ty) = crate::catalog::metadata::typed(f, creation)?;
                fields.push(creation.arc(arrow)?);
                types.push(ty);
            }
        }
        let schema = creation.arc(Schema::new(fields))?;
        let execution = ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            types.into_boxed_slice(),
            creation.storage(),
        )?;
        let shape = ConnectorSourceSchemaShape::try_new(schema, creation.storage())?;
        let source = ConnectorSourceSchemaFacts::try_new(
            shape,
            Default::default(),
            Box::default(),
            creation.storage(),
        )?;
        let storage = creation.storage();
        let (request, work) = creation.observers();
        ConnectorReadPublicSchema::try_new_typed_observed(
            &execution,
            &source,
            storage,
            |layout| request(layout).map_err(PureConnectorCompileError::Control),
            |units| work(units).map_err(PureConnectorCompileError::Control),
        )
    }
}

impl TypedConnectorReadRuntime for Runtime {
    type Table = Table;
    type Transaction = ();
    type Column = Key;
    type Execution = ();
    type Split = Split;
    fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) {}
}
impl TypedConnectorReadMetadata for Runtime {
    type PreparedSourceRead = UnsupportedPreparedSourceRead;
    type PreparedRelation = Table;
    fn prepare_relation<'a>(
        &'a self,
        _: &'a ConnectorSession,
        r: &'a ConnectorReadRelationPreparationRequest,
    ) -> BoxFuture<'a, Result<Option<Table>, Error>> {
        Box::pin(async move {
            use ConnectorReadRelationPreparationKind as K;
            let catalog = self.catalog.as_ref().ok_or_else(invalid)?;

            let K::Table {
                version,
                reference: None,
            } = r.kind()
            else {
                return Err(unsupported());
            };
            let original = r.original_table().ok_or_else(invalid)?;
            original.source.validate_owner(&catalog.key)?;
            let input = original
                .source
                .value::<Binding>(catalog.key.catalog_name.as_str())?;
            let view = &input.view;
            let name = &view.table.identity;
            let request = self.request.as_ref().ok_or_else(invalid)?;
            match version {
                ConnectorReadRelationVersion::Current if !view.historical => {}
                ConnectorReadRelationVersion::SnapshotId(id)
                    if view.historical && view.snapshot.as_ref().map(|s| s.id()) == Some(*id) => {}
                _ => return Err(unsupported()),
            }
            let revision = view.revision()?;
            if input.key != catalog.key
                || request.access_identity() != Some(&input.reader)
                || name.namespace.as_ref() != r.name().schema_name()
                || name.table.as_ref() != r.name().table_name()
                || original.table.owner() != &catalog.key.catalog_name
                || original.table.payload().as_ref() != revision.as_slice()
            {
                return Err(invalid());
            }
            let fields = view.schema.fields().iter().map(|f| f.id()).collect();
            let t = Table::freeze(view, self.install()?.handle(), fields)?;
            t.columns()?;
            Ok(Some(t))
        })
    }
    fn create_prepared_relation(
        &self,
        t: Table,
    ) -> Result<Option<TypedConnectorReadOpenedRelation<Table>>, Error> {
        Ok(Some(TypedConnectorReadOpenedRelation::new(t, None)))
    }
    fn get_table_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadRelationVersion,
        _: Option<&str>,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
    fn get_pinned_file_set_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: &ConnectorPinnedFileSet,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
    fn get_column_bindings(
        &self,
        _: &ConnectorSession,
        t: &Table,
    ) -> Result<Vec<TypedConnectorReadColumnBinding<Key>>, Error> {
        let mut cols = Vec::new();
        for key in t.columns()? {
            cols.push(TypedConnectorReadColumnBinding::new(
                key.name(),
                key.clone(),
                false,
            ));
        }
        cols.push(TypedConnectorReadColumnBinding::new(COUNT, count()?, true));
        Ok(cols)
    }
    fn final_static_facts(
        &self,
        _: &ConnectorSession,
        t: &Table,
    ) -> Result<ConnectorReadStaticFacts<Key>, Error> {
        t.facts()
    }
    fn read_public_schema(
        &self,
        _: &ConnectorSession,
        t: &Table,
        keys: &[&Key],
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<Error>> {
        if t.keys()?.iter().ne(keys.iter().copied()) {
            return Err(invalid().into());
        }
        t.schema(creation)
    }
    fn apply_relation(
        &self,
        _: &ConnectorSession,
        inputs: &[novarocks_connector_types::relation::RelationInput<'_, Table, Key>],
        proposal: &novarocks_connector_types::relation::RelationProposal,
    ) -> RelationApplication<Table, Key> {
        crate::pushdown::relation(inputs, proposal)
    }
    fn apply_filter(
        &self,
        _: &ConnectorSession,
        t: &Table,
        c: &Constraint<Key>,
    ) -> TypedConnectorReadFilterResult<Table, Key> {
        crate::pushdown::filter(t, c, |predicate| {
            // Construct the builder from the already pinned definition. No catalog I/O.
            let install = self.install()?;
            let io = install.open(self.request.clone().ok_or_else(invalid)?, None)?;
            let table = t.table(install, &io)?;
            Ok(table.new_read_builder().is_exact_filter_pushdown(predicate))
        })
    }
    fn apply_limit(
        &self,
        _: &ConnectorSession,
        _: &Table,
        _: u64,
    ) -> Result<Option<TypedConnectorReadLimitApplication<Table>>, Error> {
        Ok(None)
    }
    fn apply_projection(
        &self,
        _: &ConnectorSession,
        t: &Table,
        keys: &[Assignment<Key>],
    ) -> Result<Option<Table>, Error> {
        if keys.len() == 1 && keys[0].column() == &count()? {
            return Ok(Some(t.project(vec![])?));
        }
        let all = t.columns()?;
        if keys.is_empty()
            || keys
                .iter()
                .any(|a| all.get(a.column().output_ordinal() as usize) != Some(a.column()))
        {
            return Err(invalid());
        }
        Ok(Some(t.project(
            keys.iter().map(|a| a.column().field_id()).collect(),
        )?))
    }
    fn get_system_table_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
    ) -> Result<Option<TypedConnectorReadSystemTablePlan<Table>>, Error> {
        Ok(None)
    }
    fn get_change_window_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadChangeWindow,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
}

impl TypedConnectorSplitManager for Runtime {
    fn get_splits<'a>(
        &'a self,
        _: &'a ConnectorSession,
        t: &'a Table,
        _: &'a [Assignment<Key>],
        targets: &'a BTreeSet<Key>,
        offered: &'a Constraint<Key>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, Error>> {
        Box::pin(async move {
            let request = self.request.clone().ok_or_else(invalid)?;
            let source = crate::split_source::Source::with_hints(
                self.install()?.clone(),
                t.clone(),
                request,
                crate::pushdown::PlanningHints::new(
                    t,
                    targets,
                    crate::pushdown::unrestricted(offered),
                )?,
            )?;
            Ok(Box::new(source) as Box<dyn TypedConnectorSplitSource<Self>>)
        })
    }
}

pub(crate) struct Planning(pub(crate) Arc<Runtime>);
struct Seal(
    Arc<Runtime>,
    Arc<ReadRuntimeAdapter<Runtime>>,
    Option<novarocks_connector_types::ConnectorIdentity>,
);
struct Attempt(
    Arc<Runtime>,
    Option<novarocks_connector_types::ConnectorIdentity>,
);
impl ConnectorReadAttemptAccessSealer for Seal {
    fn seal(
        &self,
        frozen: &ConnectorReadTableHandle,
        mint: ConnectorReadAttemptAccessMint,
    ) -> Result<ConnectorReadAttemptAccessSource, Error> {
        self.1.table(frozen)?;
        Ok(mint.seal(Arc::new(Attempt(self.0.clone(), self.2.clone()))))
    }
}
impl ConnectorReadAttemptAccessReacquirer for Attempt {
    fn for_attempt<'a>(
        &'a self,
        ctx: &'a ConnectorAttemptContext,
    ) -> BoxFuture<'a, Result<ConnectorReadAttemptRuntime, Error>> {
        Box::pin(async move {
            let mut request = ctx.request().clone();
            if let Some(identity) = &self.1 {
                request = request.with_definer(identity.clone());
            }
            Ok(ConnectorReadAttemptRuntime::new(self.0.adapter(request)))
        })
    }
}
impl ConnectorReadRequestControlFactory for Planning {
    fn for_planning(
        &self,
        ctx: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, Error> {
        let request = ctx.request();
        let adapter = self.0.adapter(request.clone());
        let seal = Seal(self.0.clone(), adapter.clone(), request.definer().cloned());
        Ok(
            ConnectorReadRequestControl::connector_reacquire_attempt_access(
                adapter.clone(),
                adapter,
                Arc::new(seal),
            ),
        )
    }
    fn visit_planning_dependencies(
        &self,
        visit: &mut dyn FnMut(&novarocks_resource_api::SharedDependency) -> Result<(), Error>,
    ) -> Result<(), Error> {
        visit(&self.0.install()?.dependency()?)
    }
    fn planning_io_geometry(&self) -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
        read_io_geometry()
    }
}
pub fn read_io_geometry() -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
    // The portable option allowlist excludes scan.manifest-parallelism.
    // Ask the SDK for the same default used by the manifest scan. File
    // buffers are charged at use, never preallocated by the statement.
    let parallelism = paimon::spec::CoreOptions::new(&Default::default())
        .scan_manifest_parallelism()
        .map_err(crate::file_io::sdk_error)?;
    let headers = size_of::<Runtime>()
        + size_of::<Planning>()
        + size_of::<Seal>()
        + size_of::<ReadRuntimeAdapter<Runtime>>()
        + size_of::<ConnectorReadRequestControl>()
        + size_of::<ConnectorReadRelationPreparation>()
        + size_of::<crate::split_source::Source>();
    let bytes = std::num::NonZeroU64::new(headers as u64).ok_or_else(invalid)?;
    Ok(ConnectorMetadataMaintenanceIoGeometry::new(
        std::num::NonZeroUsize::new(parallelism).ok_or_else(invalid)?,
        bytes,
        bytes,
    ))
}
