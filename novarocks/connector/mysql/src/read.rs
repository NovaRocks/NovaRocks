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

//! Current reads pin a metadata observation, never a database snapshot.
pub(crate) mod codec;
pub(crate) mod pages;
mod push;
pub(crate) use push::{
    dynamic::bind as domain_bind,
    predicates::{comparison, null_preserving},
    render::Op,
};
#[cfg(test)]
mod tests;
use crate::{
    columns::{BoundColumn, ColumnFacts},
    config::{self, TypeOptions},
    discovery::Binding,
    metadata::Catalog,
};
use arrow_schema::{DataType, Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{
    ConnectorAttemptContext, ConnectorMetadataMaintenanceIoGeometry, ConnectorPlanningContext,
    ConnectorProcessLocalPayload, ConnectorRowMutationPreparation,
    read_stack::{adapter::*, *},
};
use novarocks_connector_types::{
    ConnectorError as Error, ConnectorErrorKind as Kind, ConnectorPinnedFileSet,
    ConnectorReadArtifactCoverage, ConnectorReadBinding, ConnectorReadChangeWindow,
    ConnectorReadDistribution, ConnectorReadExecutionSchema, ConnectorReadInputVersion,
    ConnectorReadProperties, ConnectorReadRelationVersion, ConnectorReadStaticFacts,
    ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape, Constraint, PureConnectorCompileError,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};

type Id = [u8; 16];
fn invalid() -> Error {
    Error::new(Kind::InvalidRequest, "Invalid MySQL read binding")
}
fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "MySQL requires a current table observation",
    )
}

pub(crate) struct Runtime {
    pub(crate) binding: ConnectorReadBinding,
    pub(crate) catalog: Option<Arc<Catalog>>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Key(Id, Option<u32>);
impl ColumnHandle for Key {}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Table {
    id: Id,
    remote: (String, String),
    // The coordinator seals this against the final projected target. The
    // worker receives only the concrete column projections.
    #[serde(skip)]
    mutation: Option<ConnectorProcessLocalPayload>,
    query: Option<crate::native::NativeQuery>,
    plan: Option<Box<push::Plan>>,
    columns: Vec<ColumnFacts>,
    row_count: String,
    suffix: String,
    decimals: String,
    scale: u8,
    rounding: String,
    unsupported: String,
    forced: BTreeSet<String>,
    zero: bool,
}
impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlRead")
            .field("id", &self.id)
            .field("width", &self.columns.len())
            .finish()
    }
}
impl Table {
    fn add_locators(&mut self, source: &Binding, digest: [u8; 32]) -> Result<(), Error> {
        let mut ordinal = source
            .raw
            .iter()
            .map(|c| c.ordinal)
            .max()
            .ok_or_else(invalid)?;
        for key in source.primary_key()? {
            ordinal = ordinal.checked_add(1).ok_or_else(invalid)?;
            self.columns.push(key.projection(ordinal));
        }
        let fields = self
            .bound()?
            .iter()
            .map(|column| {
                Ok(Field::new(
                    column.original.output_name(false),
                    crate::discovery::column_type(&column.mapping.output)?,
                    column.nullable,
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        ConnectorRowMutationPreparation::validate_match_source_schema_observed(
            digest,
            &Schema::new(fields),
            || Ok(()),
        )
    }

    fn requires_result_check(&self) -> bool {
        use crate::columns::AggregateWire;
        self.columns.iter().any(|c| {
            matches!(
                c.aggregate,
                Some(AggregateWire::IntegerSum | AggregateWire::DecimalSum)
            )
        })
    }
    fn project(&self, keys: &[Assignment<Key>]) -> Result<Self, Error> {
        let mut out = self.clone();
        out.columns.clear();
        if keys.len() == 1 && keys[0].column() == &Key(self.id, None) {
            return Ok(out);
        }
        if keys.is_empty() {
            return Err(invalid());
        }
        let by_ordinal = self
            .columns
            .iter()
            .map(|c| (c.ordinal, c))
            .collect::<std::collections::BTreeMap<_, _>>();
        for k in keys {
            let Key(id, Some(ordinal)) = k.column() else {
                return Err(invalid());
            };
            if id != &self.id {
                return Err(invalid());
            }
            out.columns
                .push((*by_ordinal.get(ordinal).ok_or_else(invalid)?).clone());
        }
        Ok(out)
    }
    fn keys(&self) -> Vec<Key> {
        if self.columns.is_empty() {
            vec![Key(self.id, None)]
        } else {
            self.columns
                .iter()
                .map(|c| Key(self.id, Some(c.ordinal)))
                .collect()
        }
    }
    fn bound(&self) -> Result<Vec<BoundColumn>, Error> {
        if self.scale > 38
            || (!self.suffix.is_empty()
                && !self
                    .suffix
                    .strip_prefix(" /*")
                    .and_then(|s| s.strip_suffix("*/"))
                    .is_some_and(|s| !s.contains("*/")))
        {
            return Err(invalid());
        }
        let options = TypeOptions {
            decimals: config::enum_value(config::DECIMALS, &self.decimals).ok_or_else(invalid)?,
            rounding: config::enum_value(config::ROUNDING, &self.rounding).ok_or_else(invalid)?,
            unsupported: config::enum_value(config::UNSUPPORTED, &self.unsupported)
                .ok_or_else(invalid)?,
            scale: self.scale,
        };
        self.columns
            .iter()
            .map(|c| {
                c.bind(options, &self.forced, self.zero)
                    .map_err(|_| invalid())?
                    .ok_or_else(invalid)
            })
            .collect()
    }
    fn facts(&self) -> Result<ConnectorReadStaticFacts<Key>, Error> {
        let digest = Sha256::digest(serde_json::to_vec(self).map_err(|_| invalid())?).into();
        ConnectorReadStaticFacts::try_new(
            ConnectorReadInputVersion::try_new(self.id.to_vec())?,
            digest,
            ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![])?,
            ConnectorReadArtifactCoverage::NoArtifactInputs,
            Vec::new(),
        )
    }
    fn schema(
        &self,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<Error>> {
        let mut fields = creation.reserve(self.columns.len().max(1))?;
        let mut types = creation.reserve(self.columns.len().max(1))?;
        if self.columns.is_empty() {
            fields.push(creation.arc(Field::new(&self.row_count, DataType::Int32, false))?);
            types.push(novarocks_scalar_types::FunctionValueType::new(
                DataType::Int32,
                false,
            ));
        }
        for c in self.bound()? {
            creation.work(1)?;
            let (ty, value) = crate::discovery::typed(&c, creation)?;
            fields.push(creation.arc(Field::new(
                c.original.output_name(self.query.is_some()),
                ty,
                c.nullable,
            ))?);
            types.push(value);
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

#[derive(Serialize, Deserialize)]
pub(crate) struct Split(Id, Option<Box<push::Expr>>);
impl std::fmt::Debug for Split {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlSplit")
            .field("filtered", &self.1.is_some())
            .finish()
    }
}
impl ConnectorSplit for Split {
    fn retained_size_in_bytes(&self) -> u64 {
        size_of::<Self>() as u64 + self.1.as_ref().map_or(0, |p| p.retained_size())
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
        session: &'a ConnectorSession,
        r: &'a ConnectorReadRelationPreparationRequest,
    ) -> BoxFuture<'a, Result<Option<Table>, Error>> {
        Box::pin(async move {
            use ConnectorReadRelationPreparationKind as K;
            let catalog = self.catalog.as_ref().ok_or_else(invalid)?;
            let (observation, handle, mutation) = match r.kind() {
                K::TableFunction
                | K::Table {
                    version: ConnectorReadRelationVersion::Current,
                    reference: None,
                } => {
                    let original = r.original_table().ok_or_else(invalid)?;
                    (&original.source, Some(&original.table), None)
                }
                K::RowMutationCurrent(source) if source.snapshot_id().is_none() => {
                    (source.original_source(), None, None)
                }
                K::RowMutationMatch {
                    table,
                    original_source,
                    snapshot_id: None,
                    preparation_identity,
                    source_schema_digest,
                } => (
                    original_source,
                    Some(table),
                    Some((preparation_identity, *source_schema_digest)),
                ),
                _ => return Err(unsupported()),
            };
            observation.validate_owner(&catalog.key)?;
            let source = observation.value::<Binding>(catalog.key.catalog_name.as_str())?;
            if matches!(r.kind(), K::TableFunction) != source.query.is_some()
                || source.identity.namespace.as_ref() != r.name().schema_name()
                || source.identity.table.as_ref() != r.name().table_name()
            {
                return Err(invalid());
            }
            if let Some(handle) = handle
                && (handle.owner() != &catalog.key.catalog_name
                    || serde_json::to_vec(&source.remote)
                        .map_err(|_| invalid())?
                        .as_slice()
                        != handle.payload().as_ref())
            {
                return Err(invalid());
            }
            let config = &catalog.config;
            let types = config
                .types
                .effective(Some(session))
                .map_err(|_| invalid())?;
            let suffix = config
                .annotate("", Some(session))
                .map_err(|_| Error::new(Kind::InvalidRequest, "Invalid MySQL query comment"))?;
            let mut table = Table {
                id: uuid::Uuid::now_v7().into_bytes(),
                mutation: None,
                remote: source.remote.clone(),
                query: source.query.clone(),
                plan: None,
                columns: source
                    .columns
                    .iter()
                    .map(|c| {
                        let mut facts = c.original.clone();
                        facts.comment = None;
                        facts.primary_key_ordinal = None;
                        facts
                    })
                    .collect(),
                row_count: source.row_count.to_string(),
                suffix,
                decimals: types.decimals.into(),
                rounding: types.rounding.into(),
                scale: types.scale,
                unsupported: types.unsupported.into(),
                forced: config.forced.clone(),
                zero: config.zero_to_null,
            };
            if let Some((identity, digest)) = mutation {
                table.add_locators(source, digest)?;
                table.mutation = Some(ConnectorProcessLocalPayload::new(
                    catalog.key.clone(),
                    Arc::new(identity.clone()),
                ));
            }
            Ok(Some(table))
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
        let mut cols: Vec<_> = t
            .columns
            .iter()
            .map(|c| {
                TypedConnectorReadColumnBinding::new(
                    c.output_name(t.query.is_some()),
                    Key(t.id, Some(c.ordinal)),
                    c.locator.is_some(),
                )
            })
            .collect();
        cols.push(TypedConnectorReadColumnBinding::new(
            &t.row_count,
            Key(t.id, None),
            true,
        ));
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
        if t.keys().iter().ne(keys.iter().copied()) {
            return Err(invalid().into());
        }
        t.schema(creation)
    }
    fn apply_relation(
        &self,
        session: &ConnectorSession,
        inputs: &[novarocks_connector_types::relation::RelationInput<'_, Table, Key>],
        proposal: &novarocks_connector_types::relation::RelationProposal,
    ) -> RelationApplication<Table, Key> {
        let settings = self
            .catalog
            .as_ref()
            .ok_or_else(invalid)?
            .config
            .pushdown
            .effective(Some(session))
            .map_err(|_| invalid())?;
        push::apply(inputs, proposal, settings)
    }
    fn apply_filter(
        &self,
        _: &ConnectorSession,
        _: &Table,
        _: &Constraint<Key>,
    ) -> TypedConnectorReadFilterResult<Table, Key> {
        Ok(None)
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
        Ok(Some(t.project(keys)?))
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

use push::dynamic::{Restriction, Targets};
struct Single(Option<Split>, Option<Targets>);
impl TypedConnectorSplitSource<Runtime> for Single {
    fn default_initial_wait_cap(&self) -> Option<std::time::Duration> {
        None
    }
    fn initial_dynamic_filter_wait_request(&self) -> std::time::Duration {
        self.1
            .as_ref()
            .map_or(std::time::Duration::ZERO, |t| t.wait)
    }
    fn next_batch(
        &mut self,
        max_size: usize,
        snapshot: &DynamicFilterSnapshot<Key>,
    ) -> Result<ConnectorSplitBatch<Split>, Error> {
        if max_size == 0 && self.0.is_some() {
            return Ok(ConnectorSplitBatch::empty());
        }
        let mut split = self.0.take();
        if let (Some(s), Some(targets)) = (&mut split, self.1.take()) {
            match targets.restrict(snapshot.current_predicate())? {
                Restriction::Empty => split = None,
                Restriction::Read(expr) => s.1 = expr,
            }
            tracing::debug!(
                empty = split.is_none(),
                filtered = split.as_ref().is_some_and(|s| s.1.is_some()),
                "Froze MySQL first batch"
            );
        }
        Ok(ConnectorSplitBatch::new(split.into_iter().collect(), true))
    }
    fn is_finished(&self) -> bool {
        self.0.is_none()
    }
    fn close(&mut self) -> Result<(), Error> {
        self.0 = None;
        Ok(())
    }
}
impl TypedConnectorSplitManager for Runtime {
    fn get_splits<'a>(
        &'a self,
        session: &'a ConnectorSession,
        t: &'a Table,
        _: &'a [Assignment<Key>],
        keys: &'a BTreeSet<Key>,
        constraint: &'a Constraint<Key>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, Error>> {
        Box::pin(async move {
            let settings = self
                .catalog
                .as_ref()
                .ok_or_else(invalid)?
                .config
                .pushdown
                .effective(Some(session))
                .map_err(|_| invalid())?;
            let targets = Targets::new(t, keys, settings, constraint.summary())?;
            Ok(Box::new(Single(Some(Split(t.id, None)), targets))
                as Box<dyn TypedConnectorSplitSource<Self>>)
        })
    }
}
#[derive(Clone)]
pub(crate) struct Planning(pub(crate) Arc<ReadRuntimeAdapter<Runtime>>);
impl ConnectorReadAttemptAccessSealer for Planning {
    fn seal(
        &self,
        frozen: &ConnectorReadTableHandle,
        mint: ConnectorReadAttemptAccessMint,
    ) -> Result<ConnectorReadAttemptAccessSource, Error> {
        self.0.table(frozen)?;
        Ok(mint.seal(Arc::new(self.clone())))
    }

    fn rewritten_target_fact(
        &self,
        frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorProcessLocalPayload, Error> {
        self.0.table(frozen)?.mutation.clone().ok_or_else(invalid)
    }
}

impl ConnectorReadAttemptAccessReacquirer for Planning {
    fn for_attempt<'a>(
        &'a self,
        _: &'a ConnectorAttemptContext,
    ) -> BoxFuture<'a, Result<ConnectorReadAttemptRuntime, Error>> {
        Box::pin(async move { Ok(ConnectorReadAttemptRuntime::new(self.0.clone())) })
    }
}

impl ConnectorReadRequestControlFactory for Planning {
    fn for_planning(
        &self,
        _: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, Error> {
        Ok(
            ConnectorReadRequestControl::connector_reacquire_attempt_access(
                self.0.clone(),
                self.0.clone(),
                Arc::new(self.clone()),
            ),
        )
    }
    // Preparing the read references only the original local metadata. The
    // data connection is opened later by the worker's page stream.
    fn visit_planning_dependencies(
        &self,
        visit: &mut dyn FnMut(&novarocks_resource_api::SharedDependency) -> Result<(), Error>,
    ) -> Result<(), Error> {
        visit(&novarocks_resource_api::SharedDependency::LocalHost)
    }
    fn planning_io_geometry(&self) -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
        read_io_geometry()
    }
}
pub fn read_io_geometry() -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
    let bytes = std::num::NonZeroU64::new(size_of::<Table>() as u64).ok_or_else(invalid)?;
    Ok(ConnectorMetadataMaintenanceIoGeometry::new(
        std::num::NonZeroUsize::MIN,
        bytes,
        bytes,
    ))
}
