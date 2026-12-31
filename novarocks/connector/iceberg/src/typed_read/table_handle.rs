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

//! The worker-visible Iceberg table handle and its pushdown surface.
//!
//! The handle carries exactly the facts a worker needs to read one pinned
//! snapshot of one DATA relation. Coordinator-only planning facts -- catalog
//! clients, leases, statistics ancestry, metadata-table selection -- are
//! deliberately absent: anything a worker cannot act on would only invite a
//! second resolution path on the far side of the wire.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::wire::dto;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadRelationPurpose, ConnectorTableHandle, ConnectorTransactionHandle,
    ConstraintApplicationResult, LimitApplicationResult, OrderedAssignments,
    ProjectionApplicationResult, SchemaTableName,
};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_connector_types::{
    ConnectorExpression, ConnectorValueType, Constraint, Domain, TupleDomain,
};
use novarocks_rpc_codec::connector_read::{MAX_JSON_BYTES, MAX_PATH_BYTES};

use crate::iceberg::spec::{FormatVersion, PartitionSpec, Schema, StructType, Transform, Type};
use crate::read_snapshot::PreparedReadManifestList;

use super::column_handle::{
    ColumnIdentityCategory, IcebergColumnHandle, corrupt, decode_tuple_domain, encode_tuple_domain,
    invalid,
};

pub(crate) fn validate_name_mapping_carrier(mapping: &str) -> Result<(), ConnectorError> {
    if mapping.is_empty() {
        return Err(invalid(
            "iceberg name mapping json must be non-empty when present",
        ));
    }
    Ok(())
}

/// Maximum number of storage properties carried on a table handle.
pub const MAX_STORAGE_PROPERTIES: usize = 4096;

/// Maximum number of data files one pinned file set may name.
pub const MAX_PINNED_DATA_FILES: usize = 4096;

/// Exactly the data files one read may touch.
///
/// This is a *set*, not a rule: a mutation or rewrite cohort commits a
/// replacement for precisely these files, so re-deriving the selection from
/// the snapshot, a predicate, or a size threshold would let the read and the
/// commit disagree -- which corrupts the relation instead of returning a wrong
/// answer. The set is minted by the connector's own mutation or rewrite
/// preparation and only carried by everything downstream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergPinnedDataFileSet {
    paths: BTreeSet<Arc<str>>,
    data_rewrite: bool,
}

impl IcebergPinnedDataFileSet {
    /// An empty set is legal and reads no rows; it is not "no restriction".
    pub fn try_new<P: AsRef<str>>(
        paths: impl IntoIterator<Item = P>,
    ) -> Result<Self, ConnectorError> {
        let mut set = BTreeSet::new();
        for path in paths {
            let path = path.as_ref();
            if path.is_empty() || path.len() > MAX_PATH_BYTES {
                return Err(invalid(
                    "iceberg pinned data file path must be non-empty and bounded",
                ));
            }
            if !set.insert(Arc::from(path)) {
                return Err(invalid(format!(
                    "iceberg pinned data file `{path}` is named more than once"
                )));
            }
            if set.len() > MAX_PINNED_DATA_FILES {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "iceberg pinned data file count exceeds the hard limit",
                ));
            }
        }
        Ok(Self {
            paths: set,
            data_rewrite: false,
        })
    }

    pub(crate) fn for_data_rewrite<P: AsRef<str>>(
        paths: impl IntoIterator<Item = P>,
    ) -> Result<Self, ConnectorError> {
        let mut files = Self::try_new(paths)?;
        files.data_rewrite = true;
        Ok(files)
    }

    pub const fn paths(&self) -> &BTreeSet<Arc<str>> {
        &self.paths
    }

    pub fn contains(&self, path: &str) -> bool {
        self.paths.contains(path)
    }

    pub fn len(&self) -> usize {
        self.paths.len()
    }

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    pub(crate) fn to_proto(&self) -> dto::IcebergPinnedDataFileSet {
        use dto::IcebergPinnedDataReadPurpose;
        dto::IcebergPinnedDataFileSet {
            paths: self.paths.iter().map(|path| path.to_string()).collect(),
            purpose: if self.data_rewrite {
                IcebergPinnedDataReadPurpose::DataRewrite as i32
            } else {
                IcebergPinnedDataReadPurpose::Query as i32
            },
        }
    }

    pub(crate) fn from_proto(raw: &dto::IcebergPinnedDataFileSet) -> Result<Self, ConnectorError> {
        use dto::IcebergPinnedDataReadPurpose;
        match IcebergPinnedDataReadPurpose::try_from(raw.purpose) {
            Ok(IcebergPinnedDataReadPurpose::Query) => Self::try_new(&raw.paths),
            Ok(IcebergPinnedDataReadPurpose::DataRewrite) => Self::for_data_rewrite(&raw.paths),
            _ => Err(invalid(
                "iceberg pinned data file set requires a known read purpose",
            )),
        }
    }
}

/// The exact facts one worker-visible Iceberg table handle is built from.
#[derive(Clone, Debug)]
pub struct IcebergTableHandleParams {
    pub schema_table_name: SchemaTableName,
    /// The pinned snapshot. `None` is a table that has no snapshot yet, which
    /// reads as zero rows rather than as "resolve the current snapshot".
    pub snapshot_id: Option<i64>,
    /// The FE observation shared by this relation and its sibling splits.
    /// Only a table without a snapshot has no read domain.
    pub read_domain: Option<Arc<crate::delete_semantics::ReadDomain>>,
    pub table_schema_json: String,
    /// The table's default partition spec at plan time, when it has one.
    pub spec_id: Option<i32>,
    /// Every partition spec the pinned snapshot's files may reference.
    pub partition_spec_jsons: BTreeMap<i32, String>,
    pub format_version: i32,
    /// Predicates the connector uses for pruning but does not guarantee.
    pub unenforced_predicate: TupleDomain<IcebergColumnHandle>,
    /// Predicates the connector fully evaluates during planning.
    pub enforced_predicate: TupleDomain<IcebergColumnHandle>,
    pub limit: Option<u64>,
    /// A set-shaped pushdown fact. Output order belongs to the scan node's
    /// assignments, never to this set.
    pub projected_columns: BTreeSet<IcebergColumnHandle>,
    pub name_mapping_json: Option<String>,
    pub table_location: String,
    pub storage_properties: BTreeMap<String, String>,
    /// `None` reads the whole pinned snapshot. `Some` reads exactly this file
    /// set, with no pruning of any kind applied on top of it.
    pub pinned_data_files: Option<IcebergPinnedDataFileSet>,
}

/// One original unqualified DELETE read. Its immutable list may be consumed
/// by both the probe and the later matching read under the same request.
#[derive(Debug, Default)]
pub(crate) struct OriginalDeleteFilter {
    manifest_list: tokio::sync::OnceCell<Arc<PreparedReadManifestList>>,
}

impl OriginalDeleteFilter {
    pub(crate) async fn prepare_manifest_list(
        &self,
        table: &crate::iceberg::table::Table,
        snapshot_id: i64,
        context: &ConnectorRequestContext,
    ) -> Result<Arc<PreparedReadManifestList>, ConnectorError> {
        context.check_active()?;
        let prepared = self
            .manifest_list
            .get_or_try_init(|| {
                PreparedReadManifestList::prepare(table, snapshot_id, Some(context))
            })
            .await?;
        context.check_active()?;
        prepared.validate_observation(table.metadata(), snapshot_id)?;
        Ok(Arc::clone(prepared))
    }
}

impl PartialEq for OriginalDeleteFilter {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for OriginalDeleteFilter {}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
enum DeleteFilterProof {
    #[default]
    NotRequested,
    Pending(Arc<OriginalDeleteFilter>),
    Complete(Arc<OriginalDeleteFilter>),
    Refused,
}

/// One planned read of one pinned Iceberg snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergTableHandle {
    schema_table_name: SchemaTableName,
    snapshot_id: Option<i64>,
    read_domain: Option<Arc<crate::delete_semantics::ReadDomain>>,
    table_schema_json: Arc<str>,
    aggregate_state_owner: Option<uuid::Uuid>,
    scalar_integer_domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    spec_id: Option<i32>,
    partition_spec_jsons: BTreeMap<i32, String>,
    format_version: i32,
    unenforced_predicate: TupleDomain<IcebergColumnHandle>,
    enforced_predicate: TupleDomain<IcebergColumnHandle>,
    limit: Option<u64>,
    projected_columns: BTreeSet<IcebergColumnHandle>,
    name_mapping_json: Option<Arc<str>>,
    table_location: Arc<str>,
    storage_properties: BTreeMap<String, String>,
    pinned_data_files: Option<IcebergPinnedDataFileSet>,
    mutation_partition_type_json: Option<Arc<str>>,
    // Preparation-only policy. The resulting read columns carry their own
    // frozen declarations; this flag never enters a worker recipe.
    mv_content_target: bool,
    mv_partition_selection: bool,
    exact_source_slice: Option<Arc<super::exact_source_slice::IcebergExactSourcePartitionSlice>>,
    rewritten_target: Option<crate::commit::conflict_scope::RewrittenTargetBinding>,
    // FE preparation fact. A reconstructed table handle starts without it.
    read_purpose: ConnectorReadRelationPurpose,
    prepared_manifest_list: Option<Arc<PreparedReadManifestList>>,
    delete_filter_proof: DeleteFilterProof,
}

impl IcebergTableHandle {
    pub fn try_new(params: IcebergTableHandleParams) -> Result<Self, ConnectorError> {
        Self::try_new_checked(params, &mut || Ok(()))
    }

    pub(crate) fn try_new_checked(
        params: IcebergTableHandleParams,
        check: &mut dyn FnMut() -> Result<(), ConnectorError>,
    ) -> Result<Self, ConnectorError> {
        check()?;
        let IcebergTableHandleParams {
            schema_table_name,
            snapshot_id,
            read_domain,
            table_schema_json,
            spec_id,
            partition_spec_jsons,
            format_version,
            unenforced_predicate,
            enforced_predicate,
            limit,
            projected_columns,
            name_mapping_json,
            table_location,
            storage_properties,
            pinned_data_files,
        } = params;

        // A file set names files of one snapshot. Without a snapshot there is
        // no relation state those names belong to, so the pin would be a list
        // of paths with nothing to check them against.
        if pinned_data_files.is_some() && snapshot_id.is_none() {
            return Err(invalid(
                "iceberg pinned data file set requires a pinned snapshot",
            ));
        }

        if !(1..=3).contains(&format_version) {
            return Err(invalid(
                "iceberg format version must be 1, 2, or 3".to_string(),
            ));
        }
        if table_schema_json.is_empty() {
            return Err(invalid("iceberg table schema json must be non-empty"));
        }
        // Parsing here is the fail-fast point: a handle that cannot be turned
        // back into a schema would only fail later, on a worker, after the
        // split has already been scheduled.
        check()?;
        let schema = crate::metadata_json::from_str::<Schema>(&table_schema_json)
            .map_err(|error| invalid(format!("iceberg table schema json is invalid: {error}")))?;

        if table_location.is_empty() || table_location.len() > MAX_PATH_BYTES {
            return Err(invalid(
                "iceberg table location must be non-empty and bounded",
            ));
        }
        if let Some(name_mapping_json) = name_mapping_json.as_deref() {
            validate_name_mapping_carrier(name_mapping_json)?;
        }
        if storage_properties.len() > MAX_STORAGE_PROPERTIES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "iceberg storage property count exceeds the hard limit",
            ));
        }
        for (declared_spec_id, spec_json) in &partition_spec_jsons {
            check()?;
            let spec = parse_partition_spec(spec_json)?;
            if spec.spec_id() != *declared_spec_id {
                return Err(invalid(format!(
                    "iceberg partition spec json declares spec id {} under key {declared_spec_id}",
                    spec.spec_id()
                )));
            }
        }
        if let Some(spec_id) = spec_id
            && !partition_spec_jsons.contains_key(&spec_id)
        {
            return Err(invalid(
                "iceberg default partition spec id has no partition spec json",
            ));
        }

        match (snapshot_id, read_domain.as_ref()) {
            (None, None) => {}
            (Some(snapshot), Some(domain)) => {
                check()?;
                let endpoint = domain.endpoint();
                if endpoint.snapshot_id() != snapshot
                    || endpoint
                        .schema()
                        .map_err(|error| invalid(error.to_string()))?
                        != schema
                    || endpoint.partition_spec_jsons().len() != partition_spec_jsons.len()
                {
                    return Err(invalid(
                        "iceberg read domain differs from the pinned table facts",
                    ));
                }
                for (spec_id, json) in &partition_spec_jsons {
                    let Some(expected) = endpoint.partition_spec_jsons().get(spec_id) else {
                        return Err(invalid("iceberg read domain omits a pinned partition spec"));
                    };
                    check()?;
                    let expected: serde_json::Value = crate::metadata_json::from_str(expected)
                        .map_err(|error| invalid(error.to_string()))?;
                    check()?;
                    let received: serde_json::Value = crate::metadata_json::from_str(json)
                        .map_err(|error| invalid(error.to_string()))?;
                    check()?;
                    if expected != received {
                        return Err(invalid(
                            "iceberg read domain partition spec differs from the table",
                        ));
                    }
                }
            }
            _ => {
                return Err(invalid(
                    "iceberg pinned snapshot requires its explicit read domain",
                ));
            }
        }

        Ok(Self {
            schema_table_name,
            snapshot_id,
            read_domain,
            table_schema_json: Arc::from(table_schema_json.as_str()),
            aggregate_state_owner: None,
            scalar_integer_domains: BTreeMap::new(),
            spec_id,
            partition_spec_jsons,
            format_version,
            unenforced_predicate,
            enforced_predicate,
            limit,
            projected_columns,
            name_mapping_json: name_mapping_json.map(|value| Arc::from(value.as_str())),
            table_location: Arc::from(table_location.as_str()),
            storage_properties,
            pinned_data_files,
            mutation_partition_type_json: None,
            mv_content_target: false,
            mv_partition_selection: false,
            exact_source_slice: None,
            rewritten_target: None,
            read_purpose: ConnectorReadRelationPurpose::FullObservation,
            prepared_manifest_list: None,
            delete_filter_proof: DeleteFilterProof::NotRequested,
        })
    }

    pub(crate) fn with_read_purpose(mut self, purpose: ConnectorReadRelationPurpose) -> Self {
        self.read_purpose = purpose;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_static_manifest_pruning(self) -> Self {
        self.with_read_purpose(ConnectorReadRelationPurpose::OrdinaryBaseTableScan)
    }

    pub(crate) const fn allows_static_manifest_pruning(&self) -> bool {
        matches!(
            self.read_purpose,
            ConnectorReadRelationPurpose::OrdinaryBaseTableScan
        )
    }

    pub(crate) const fn ordinary_table_query(&self) -> bool {
        matches!(
            self.read_purpose,
            ConnectorReadRelationPurpose::OrdinaryBaseTableScan
                | ConnectorReadRelationPurpose::OrdinaryFullTableScan
        )
    }

    pub(crate) const fn aggregate_state_owner(&self) -> Option<uuid::Uuid> {
        self.aggregate_state_owner
    }

    pub(crate) fn with_aggregate_state_owner(
        mut self,
        owner: Option<uuid::Uuid>,
    ) -> Result<Self, ConnectorError> {
        if let Some(owner) = owner
            && (self.format_version != 3
                || self
                    .read_domain
                    .as_ref()
                    .is_some_and(|domain| domain.endpoint().table_uuid() == owner))
        {
            return Err(invalid(
                "Iceberg aggregate state table read has invalid ownership",
            ));
        }
        self.aggregate_state_owner = owner;
        Ok(self)
    }

    pub(crate) fn with_mv_content_target(mut self) -> Self {
        self.mv_content_target = true;
        self
    }

    pub(crate) const fn is_mv_content_target(&self) -> bool {
        self.mv_content_target
    }

    pub(crate) fn with_exact_source_slice(
        mut self,
        slice: super::exact_source_slice::IcebergExactSourcePartitionSlice,
    ) -> Self {
        self.exact_source_slice = Some(Arc::new(slice));
        self
    }

    pub(crate) fn exact_source_slice(
        &self,
    ) -> Option<&super::exact_source_slice::IcebergExactSourcePartitionSlice> {
        self.exact_source_slice.as_deref()
    }

    pub(crate) fn with_mv_partition_selection(mut self) -> Self {
        self.mv_partition_selection = true;
        self
    }

    pub(crate) const fn has_mv_partition_selection(&self) -> bool {
        self.mv_partition_selection
    }

    pub(crate) fn with_mutation_partition_type(
        mut self,
        json: Option<String>,
    ) -> Result<Self, ConnectorError> {
        if json
            .as_ref()
            .is_some_and(|json| json.is_empty() || json.len() > MAX_JSON_BYTES)
        {
            return Err(invalid(
                "Iceberg mutation partition JSON must be non-empty and bounded",
            ));
        }
        self.mutation_partition_type_json = json.map(Arc::from);
        if let Some(schema) = self.mutation_metadata()? {
            let version = match self.format_version {
                2 => FormatVersion::V2,
                3 => FormatVersion::V3,
                _ => {
                    return Err(invalid(
                        "Iceberg mutation metadata requires format v2 or v3",
                    ));
                }
            };
            let specs = self
                .partition_spec_jsons
                .keys()
                .map(|id| self.parse_partition_spec(*id))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(domain) = &self.read_domain {
                let expected = super::schema_binding::MutationMetadataSchema::from_endpoint(
                    domain.endpoint(),
                    version,
                    specs,
                )?;
                if !schema.can_project_from(&expected, version) {
                    return Err(invalid(
                        "Iceberg mutation partition differs from the pinned read domain",
                    ));
                }
            } else {
                let field_ids = specs
                    .iter()
                    .flat_map(|spec| spec.fields().iter().map(|field| field.field_id))
                    .collect::<BTreeSet<_>>();
                if !field_ids.into_iter().eq(schema
                    .partition_type()
                    .fields()
                    .iter()
                    .map(|field| field.id))
                {
                    return Err(invalid(
                        "Iceberg empty mutation partition differs from its frozen spec inventory",
                    ));
                }
            }
        }
        Ok(self)
    }

    pub(crate) fn mutation_partition_type_json(&self) -> Option<&str> {
        self.mutation_partition_type_json.as_deref()
    }

    pub(crate) fn mutation_metadata(
        &self,
    ) -> Result<Option<super::schema_binding::MutationMetadataSchema>, ConnectorError> {
        self.mutation_partition_type_json
            .as_deref()
            .map(|json| {
                let partition = crate::metadata_json::from_str(json).map_err(|error| {
                    invalid(format!(
                        "Iceberg mutation partition JSON is invalid: {error}"
                    ))
                })?;
                super::schema_binding::MutationMetadataSchema::from_type(partition)
            })
            .transpose()
    }

    pub const fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    pub fn read_domain(&self) -> Option<&Arc<crate::delete_semantics::ReadDomain>> {
        self.read_domain.as_ref()
    }

    /// The exact file set this read is restricted to, when it has one.
    pub const fn pinned_data_files(&self) -> Option<&IcebergPinnedDataFileSet> {
        self.pinned_data_files.as_ref()
    }

    pub(crate) fn is_data_rewrite_read(&self) -> bool {
        self.pinned_data_files()
            .is_some_and(|files| files.data_rewrite)
    }

    /// Whether planning may narrow this read at all.
    ///
    /// A pinned file set is the read's whole definition. A filter or a limit
    /// accepted on top of it would let a pushdown decide which of the pinned
    /// files -- or how many of their rows -- reach the reader, and a rewrite
    /// that reads less than its commit replaces corrupts the relation rather
    /// than returning a wrong answer. The engine keeps every predicate and its
    /// own limit operator for such a read.
    pub const fn accepts_pushdown(&self) -> bool {
        self.pinned_data_files.is_none()
    }

    pub(crate) fn with_scalar_integer_domains(
        self,
        domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    ) -> Result<Self, ConnectorError> {
        let schema = self.parse_table_schema()?;
        crate::scalar_integer_domain::validate_schema(&schema, &domains)?;
        if domains.keys().any(|id| schema.field_by_id(*id).is_none()) {
            return Err(invalid(
                "Iceberg relation declaration names an absent field",
            ));
        }
        self.with_projected_domains(domains)
    }

    /// The source table has already validated these IDs at this schema.
    pub(crate) fn with_projected_domains(
        mut self,
        domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    ) -> Result<Self, ConnectorError> {
        for column in self
            .projected_columns
            .iter()
            .chain(
                self.unenforced_predicate
                    .domains()
                    .into_iter()
                    .flat_map(|map| map.keys()),
            )
            .chain(
                self.enforced_predicate
                    .domains()
                    .into_iter()
                    .flat_map(|map| map.keys()),
            )
        {
            if column.scalar_integer_domain() != domains.get(&column.base_field_id()).copied() {
                return Err(invalid(
                    "Iceberg column declaration differs from its frozen relation",
                ));
            }
        }
        self.scalar_integer_domains = domains;
        Ok(self)
    }

    pub(crate) fn scalar_integer_domains(
        &self,
    ) -> &crate::scalar_integer_domain::ScalarIntegerDomains {
        &self.scalar_integer_domains
    }

    pub fn table_schema_json(&self) -> &str {
        &self.table_schema_json
    }

    pub const fn spec_id(&self) -> Option<i32> {
        self.spec_id
    }

    pub const fn partition_spec_jsons(&self) -> &BTreeMap<i32, String> {
        &self.partition_spec_jsons
    }

    pub const fn format_version(&self) -> i32 {
        self.format_version
    }

    pub(crate) const fn table_format(&self) -> FormatVersion {
        match self.format_version {
            1 => FormatVersion::V1,
            2 => FormatVersion::V2,
            _ => FormatVersion::V3,
        }
    }

    pub(crate) fn with_rewritten_target(
        mut self,
        binding: crate::commit::conflict_scope::RewrittenTargetBinding,
    ) -> Self {
        self.rewritten_target = Some(binding);
        self
    }

    pub(crate) fn rewritten_target(
        &self,
    ) -> Option<crate::commit::conflict_scope::RewrittenTargetBinding> {
        self.rewritten_target.clone()
    }

    pub(crate) fn with_prepared_manifest_list(
        mut self,
        list: Option<Arc<PreparedReadManifestList>>,
        original_delete_target: Option<Arc<OriginalDeleteFilter>>,
    ) -> Result<Self, ConnectorError> {
        if let Some(list) = &list {
            let domain = self
                .read_domain()
                .ok_or_else(|| invalid("Prepared list has no Iceberg read domain"))?;
            list.validate(domain)?;
        }
        self.prepared_manifest_list = list;
        if let Some(origin) = original_delete_target {
            self.delete_filter_proof = DeleteFilterProof::Pending(origin);
        }
        Ok(self)
    }

    pub(crate) fn prepared_manifest_list(&self) -> Option<&Arc<PreparedReadManifestList>> {
        self.prepared_manifest_list.as_ref()
    }

    pub(crate) fn complete_delete_filter(&self) -> Option<&Arc<OriginalDeleteFilter>> {
        match &self.delete_filter_proof {
            DeleteFilterProof::Complete(origin) => Some(origin),
            _ => None,
        }
    }

    pub(crate) fn absorption_spec_ids(&self) -> impl Iterator<Item = i32> + Clone + '_ {
        let observed = self.prepared_manifest_list().map(|list| list.spec_ids());
        let use_inventory = observed.is_none() && self.snapshot_id.is_some();
        let default = if observed.is_none() && self.snapshot_id.is_none() {
            self.spec_id
        } else {
            None
        };
        observed
            .into_iter()
            .flatten()
            .copied()
            .chain(default)
            .chain(
                self.partition_spec_jsons
                    .keys()
                    .copied()
                    .filter(move |_| use_inventory),
            )
    }

    pub(crate) fn validate_partition_filter(
        &self,
        columns: &[&IcebergColumnHandle],
    ) -> Result<(), ConnectorError> {
        let Some(id) = self.spec_id else {
            return Ok(());
        };
        if !self.enforced_predicate.is_all() {
            return Ok(());
        }
        let spec = self.parse_partition_spec(id)?;
        let mut required = Vec::new();
        for field in spec
            .fields()
            .iter()
            .filter(|field| field.transform != Transform::Void)
        {
            if columns
                .iter()
                .copied()
                .chain(self.unenforced_predicate.columns())
                .any(|column| column.base_field_id() == field.source_id)
            {
                return Ok(());
            }
            required.push(field.source_id);
        }
        if required.is_empty() {
            return Ok(());
        }
        let schema = self.parse_table_schema()?;
        let names = required
            .iter()
            .map(|id| {
                schema
                    .field_by_id(*id)
                    .map(|field| field.name.as_str())
                    .ok_or_else(|| invalid(format!("Unknown Iceberg partition source id {id}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Err(ConnectorError::partition_filter_required(
            self.schema_table_name.schema_name(),
            self.schema_table_name.table_name(),
            &names,
        ))
    }

    pub(crate) fn filter_spec_ids(&self) -> Vec<i32> {
        if !matches!(self.delete_filter_proof, DeleteFilterProof::NotRequested) {
            return self.absorption_spec_ids().collect();
        }
        match self.prepared_manifest_list() {
            Some(list) => list.data_spec_ids().to_vec(),
            None => self.partition_spec_jsons.keys().copied().collect(),
        }
    }

    fn record_delete_filter(&mut self, complete: bool) {
        self.delete_filter_proof = match std::mem::take(&mut self.delete_filter_proof) {
            DeleteFilterProof::Pending(origin) | DeleteFilterProof::Complete(origin)
                if complete =>
            {
                DeleteFilterProof::Complete(origin)
            }
            DeleteFilterProof::Pending(_) | DeleteFilterProof::Complete(_) => {
                DeleteFilterProof::Refused
            }
            prior => prior,
        };
    }

    pub const fn unenforced_predicate(&self) -> &TupleDomain<IcebergColumnHandle> {
        &self.unenforced_predicate
    }

    pub const fn enforced_predicate(&self) -> &TupleDomain<IcebergColumnHandle> {
        &self.enforced_predicate
    }

    pub const fn limit(&self) -> Option<u64> {
        self.limit
    }

    pub const fn projected_columns(&self) -> &BTreeSet<IcebergColumnHandle> {
        &self.projected_columns
    }

    pub fn name_mapping_json(&self) -> Option<&str> {
        self.name_mapping_json.as_deref()
    }

    pub fn table_location(&self) -> &str {
        &self.table_location
    }

    pub const fn storage_properties(&self) -> &BTreeMap<String, String> {
        &self.storage_properties
    }

    /// The frozen table schema this handle pins.
    pub fn parse_table_schema(&self) -> Result<Schema, ConnectorError> {
        crate::metadata_json::from_str::<Schema>(&self.table_schema_json)
            .map_err(|error| invalid(format!("iceberg table schema json is invalid: {error}")))
    }

    /// One of the partition specs the pinned snapshot may reference.
    pub fn parse_partition_spec(&self, spec_id: i32) -> Result<PartitionSpec, ConnectorError> {
        let spec_json = self.partition_spec_jsons.get(&spec_id).ok_or_else(|| {
            invalid(format!(
                "iceberg partition spec id {spec_id} is not carried by this table handle"
            ))
        })?;
        parse_partition_spec(spec_json)
    }

    /// A partition spec with its partition type resolved for `domain`.
    pub(crate) fn resolve_partition_spec(
        &self,
        domain: &crate::delete_semantics::ReadDomain,
        spec_id: i32,
    ) -> Result<(PartitionSpec, StructType), ConnectorError> {
        // An unknown spec is reported by its id.
        let spec = self.parse_partition_spec(spec_id)?;
        let partition_type = domain
            .endpoint()
            .partition_type(spec_id)
            .map_err(|error| corrupt(error.to_string()))?;
        Ok((spec, partition_type))
    }

    /// The predicate a worker or split source must still satisfy on top of
    /// what planning already proved.
    pub fn effective_predicate(&self) -> Result<TupleDomain<IcebergColumnHandle>, ConnectorError> {
        self.enforced_predicate
            .intersect(&self.unenforced_predicate)
    }

    /// Split-open still receives the original SQL offer. Convert it under the
    /// same frozen field declarations as the negotiated handle before joining
    /// the two pruning constraints.
    pub(crate) fn split_pruning_predicate(
        &self,
        offered: &TupleDomain<IcebergColumnHandle>,
        schema: Option<&Schema>,
    ) -> Result<TupleDomain<IcebergColumnHandle>, ConnectorError> {
        let parsed;
        let schema = match schema {
            Some(schema) => schema,
            None => {
                parsed = self.parse_table_schema()?;
                &parsed
            }
        };
        self.effective_predicate()?
            .intersect(physical_domains(offered, schema)?.as_ref())
    }

    /// Accept domains proved by every partition spec used in the snapshot.
    /// Other transferable domains still prune while SQL keeps its residual.
    pub fn apply_filter(
        &self,
        constraint: &Constraint<IcebergColumnHandle>,
    ) -> Result<ConstraintApplicationResult<Self, IcebergColumnHandle>, ConnectorError> {
        let remaining_expression = if constraint.expression().is_constant_true() {
            None
        } else {
            Some(constraint.expression().clone())
        };

        let Some(summary_domains) = constraint.summary().domains() else {
            // An unsatisfiable summary is fully enforced: the scan provably
            // returns no rows, so no residual filter is needed.
            let mut handle = self.clone();
            handle.enforced_predicate = TupleDomain::none();
            handle.record_delete_filter(
                remaining_expression.is_none() && handle.unenforced_predicate.is_all(),
            );
            return Ok(ConstraintApplicationResult::new(
                handle,
                TupleDomain::all(),
                remaining_expression,
                false,
            ));
        };

        let specs = self
            .filter_spec_ids()
            .into_iter()
            .map(|id| self.parse_partition_spec(id))
            .collect::<Result<Vec<_>, _>>()?;
        let schema = self.parse_table_schema()?;
        let mut enforced: BTreeMap<IcebergColumnHandle, Domain> = BTreeMap::new();
        let mut unenforced: BTreeMap<IcebergColumnHandle, Domain> = BTreeMap::new();
        let mut remaining: BTreeMap<IcebergColumnHandle, Domain> = BTreeMap::new();
        for (column, domain) in summary_domains {
            if column.scalar_integer_domain()
                != self
                    .scalar_integer_domains
                    .get(&column.base_field_id())
                    .copied()
                || column
                    .scalar_integer_domain()
                    .is_some_and(|declaration| domain.value_type() != declaration.value_type())
            {
                return Err(invalid(
                    "Iceberg filter differs from its frozen scalar integer declaration",
                ));
            }
            if !is_pushable(column) {
                remaining.insert(column.clone(), domain.clone());
                continue;
            }
            // SQL VARBINARY bounds can have any width; Iceberg Fixed
            // comparisons require the original declared width.
            if domain.value_type() == ConnectorValueType::Varbinary
                && matches!(
                    super::column_handle::parse_type(column.type_json(), "type_json")?,
                    Type::Primitive(crate::iceberg::spec::PrimitiveType::Fixed(_))
                )
            {
                remaining.insert(column.clone(), domain.clone());
                continue;
            }
            // The worker applies exact file path domains to the same projected
            // split column on both formats. They are not metadata DELETE proofs.
            use super::schema_binding::IcebergMetadataColumn as M;
            if matches!(self.delete_filter_proof, DeleteFilterProof::NotRequested)
                && matches!(
                    M::from_field_id(column.base_field_id()),
                    Some(M::FilePath | M::PartitionPath)
                )
            {
                enforced.insert(column.clone(), domain.clone());
                continue;
            }

            let storage_domain = if matches!(domain.value_type(), ConnectorValueType::Temporal(_)) {
                let Some(projected) = project_temporal_domain(&schema, column, domain) else {
                    remaining.insert(column.clone(), domain.clone());
                    continue;
                };
                projected
            } else {
                domain.clone()
            };
            let field_id = column.base_field_id();
            let can_enforce = super::schema_binding::IcebergMetadataColumn::from_field_id(field_id)
                .is_none()
                && schema
                    .as_struct()
                    .field_by_id(field_id)
                    .is_some_and(|field| {
                        let Type::Primitive(primitive) = field.field_type.as_ref() else {
                            return false;
                        };
                        !specs.is_empty()
                            && specs.iter().all(|spec| {
                                spec.fields().iter().any(|field| {
                                    field.source_id == field_id
                                        && super::absorption::transform_absorbs(
                                            primitive,
                                            &field.transform,
                                            &storage_domain,
                                        )
                                })
                            })
                    });
            if can_enforce {
                enforced.insert(column.clone(), storage_domain);
            } else {
                unenforced.insert(column.clone(), storage_domain);
                remaining.insert(column.clone(), domain.clone());
            }
        }

        let mut handle = self.clone();
        handle.enforced_predicate = self
            .enforced_predicate
            .intersect(&TupleDomain::with_column_domains(enforced)?)?;
        handle.unenforced_predicate = self
            .unenforced_predicate
            .intersect(&TupleDomain::with_column_domains(unenforced)?)?;

        let remaining = TupleDomain::with_column_domains(remaining)?;
        handle.record_delete_filter(
            !summary_domains.is_empty()
                && remaining.is_all()
                && remaining_expression.is_none()
                && handle.unenforced_predicate.is_all(),
        );
        Ok(ConstraintApplicationResult::new(
            handle,
            remaining,
            remaining_expression,
            false,
        ))
    }

    /// Record the projected column set without touching output order.
    ///
    /// `projected_columns` is a set: it tells the reader which columns to bind,
    /// not in which order to emit them. The ordered assignments are returned
    /// unchanged because they, not this handle, are the output authority.
    pub fn apply_projection(
        &self,
        assignments: &OrderedAssignments<IcebergColumnHandle>,
    ) -> Result<ProjectionApplicationResult<Self, IcebergColumnHandle>, ConnectorError> {
        let projections = assignments
            .as_slice()
            .iter()
            .map(|assignment| ConnectorExpression::Variable {
                name: Arc::from(assignment.variable()),
                value_type: assignment.value_type(),
            })
            .collect::<Vec<_>>();

        let mut handle = self.clone();
        handle.projected_columns = assignments.projected_column_set();
        for column in &handle.projected_columns {
            if column.scalar_integer_domain()
                != handle
                    .scalar_integer_domains
                    .get(&column.base_field_id())
                    .copied()
            {
                return Err(invalid(
                    "Iceberg projection differs from its frozen scalar integer declaration",
                ));
            }
        }

        Ok(ProjectionApplicationResult::new(
            handle,
            projections,
            assignments.clone(),
            false,
        ))
    }

    /// Record a row limit the connector may use while enumerating splits.
    ///
    /// The limit is only *guaranteed* when it is zero: a nonzero limit cannot
    /// be honored by the connector alone because deletes are applied per split
    /// and no split knows how many rows its siblings produced. The engine
    /// therefore keeps its own limit operator in every other case.
    pub fn apply_limit(&self, limit: u64) -> Result<LimitApplicationResult<Self>, ConnectorError> {
        let effective = match self.limit {
            Some(existing) => existing.min(limit),
            None => limit,
        };
        let mut handle = self.clone();
        handle.limit = Some(effective);
        Ok(LimitApplicationResult::new(handle, effective == 0, false))
    }

    pub fn to_proto(&self) -> dto::IcebergTableHandle {
        dto::IcebergTableHandle {
            aggregate_state_owner_uuid: self.aggregate_state_owner.map(|owner| owner.to_string()),
            schema_table_name: Some(dto::SchemaTableName {
                schema_name: self.schema_table_name.schema_name().to_string(),
                table_name: self.schema_table_name.table_name().to_string(),
            }),
            snapshot_id: self.snapshot_id,
            read_domain: self
                .read_domain
                .as_deref()
                .map(super::split::encode_read_domain),
            table_schema_json: self.table_schema_json.to_string(),
            mutation_partition_type_json: self.mutation_partition_type_json().map(str::to_owned),
            spec_id: self.spec_id,
            partition_spec_jsons: self.partition_spec_jsons.clone(),
            format_version: self.format_version,
            unenforced_predicate: Some(encode_tuple_domain(&self.unenforced_predicate)),
            enforced_predicate: Some(encode_tuple_domain(&self.enforced_predicate)),
            limit: self.limit,
            projected_columns: self
                .projected_columns
                .iter()
                .map(IcebergColumnHandle::to_proto)
                .collect(),
            name_mapping_json: self
                .name_mapping_json
                .as_ref()
                .map(|value| value.to_string()),
            table_location: self.table_location.to_string(),
            storage_properties: self.storage_properties.clone(),
            scalar_integer_domains: self
                .scalar_integer_domains
                .iter()
                .map(|(id, domain)| (*id, domain.name().to_string()))
                .collect(),
            pinned_data_files: self
                .pinned_data_files
                .as_ref()
                .map(IcebergPinnedDataFileSet::to_proto),
        }
    }

    pub fn from_proto(raw: &dto::IcebergTableHandle) -> Result<Self, ConnectorError> {
        let schema_table_name = raw
            .schema_table_name
            .as_ref()
            .ok_or_else(|| invalid("iceberg table handle requires a schema table name"))?;
        let mut projected_columns = BTreeSet::new();
        for column in &raw.projected_columns {
            let column = IcebergColumnHandle::from_proto(column)?;
            if !projected_columns.insert(column) {
                return Err(invalid(
                    "iceberg table handle projected columns must be unique",
                ));
            }
        }
        let unenforced_predicate = raw
            .unenforced_predicate
            .as_ref()
            .ok_or_else(|| invalid("iceberg table handle requires an unenforced predicate"))?;
        let enforced_predicate = raw
            .enforced_predicate
            .as_ref()
            .ok_or_else(|| invalid("iceberg table handle requires an enforced predicate"))?;

        Self::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new(
                &schema_table_name.schema_name,
                &schema_table_name.table_name,
            )?,
            snapshot_id: raw.snapshot_id,
            read_domain: raw
                .read_domain
                .as_ref()
                .map(super::split::decode_read_domain)
                .transpose()?,
            table_schema_json: raw.table_schema_json.clone(),
            spec_id: raw.spec_id,
            partition_spec_jsons: raw.partition_spec_jsons.clone(),
            format_version: raw.format_version,
            unenforced_predicate: decode_tuple_domain(unenforced_predicate)?,
            enforced_predicate: decode_tuple_domain(enforced_predicate)?,
            limit: raw.limit,
            projected_columns,
            name_mapping_json: raw.name_mapping_json.clone(),
            table_location: raw.table_location.clone(),
            storage_properties: raw.storage_properties.clone(),
            pinned_data_files: raw
                .pinned_data_files
                .as_ref()
                .map(IcebergPinnedDataFileSet::from_proto)
                .transpose()?,
        })?
        .with_aggregate_state_owner(
            raw.aggregate_state_owner_uuid
                .as_deref()
                .map(crate::document_storage::keyed::aggregate_state::parse_read_storage_owner)
                .transpose()?,
        )?
        .with_mutation_partition_type(raw.mutation_partition_type_json.clone())?
        .with_scalar_integer_domains(
            raw.scalar_integer_domains
                .iter()
                .map(|(id, value)| {
                    Ok((
                        *id,
                        crate::scalar_integer_domain::ScalarIntegerDomain::parse(value)?,
                    ))
                })
                .collect::<Result<_, novarocks_connector_types::ConnectorError>>()?,
        )
    }
}

impl ConnectorTableHandle for IcebergTableHandle {
    fn schema_table_name(&self) -> &SchemaTableName {
        &self.schema_table_name
    }
}

/// Whether a column's domain can participate in Iceberg pushdown at all.
///
/// Manifests describe whole top-level columns; a nested field has no manifest
/// statistics and no partition value of its own, and a non-primitive column
/// has no comparable domain.
fn is_pushable(column: &IcebergColumnHandle) -> bool {
    column.is_base_column()
        && column.base_column_identity().category() == ColumnIdentityCategory::Primitive
}

/// Restate SQL temporal domains in the values the table stores. A domain
/// without such a form is dropped, so it restricts nothing.
pub(crate) fn physical_domains<'a>(
    offered: &'a TupleDomain<IcebergColumnHandle>,
    schema: &Schema,
) -> Result<Cow<'a, TupleDomain<IcebergColumnHandle>>, ConnectorError> {
    let is_temporal =
        |domain: &Domain| matches!(domain.value_type(), ConnectorValueType::Temporal(_));
    let Some(domains) = offered
        .domains()
        .filter(|domains| domains.values().any(is_temporal))
    else {
        return Ok(Cow::Borrowed(offered));
    };
    let domains = domains
        .iter()
        .filter_map(|(column, domain)| {
            if is_temporal(domain) {
                project_temporal_domain(schema, column, domain)
            } else {
                Some(domain.clone())
            }
            .map(|domain| (column.clone(), domain))
        })
        .collect();
    TupleDomain::with_column_domains(domains).map(Cow::Owned)
}

fn project_temporal_domain(
    schema: &Schema,
    column: &IcebergColumnHandle,
    domain: &Domain,
) -> Option<Domain> {
    if !is_pushable(column) {
        return None;
    }
    let field = schema.field_by_id(column.base_field_id())?;
    let Type::Primitive(primitive) = field.field_type.as_ref() else {
        return None;
    };
    crate::temporal::project_domain(primitive, domain)
}

/// The source field IDs one partition spec partitions by with the identity
/// transform.
pub fn identity_partition_source_field_ids(spec: &PartitionSpec) -> BTreeSet<i32> {
    spec.fields()
        .iter()
        .filter(|field| field.transform == Transform::Identity)
        .map(|field| field.source_id)
        .collect()
}

fn parse_partition_spec(spec_json: &str) -> Result<PartitionSpec, ConnectorError> {
    if spec_json.is_empty() {
        return Err(invalid("iceberg partition spec json must be non-empty"));
    }
    crate::metadata_json::from_str::<PartitionSpec>(spec_json)
        .map_err(|error| invalid(format!("iceberg partition spec json is invalid: {error}")))
}

/// Trino's Hive-shaped transaction marker, reused unchanged by Iceberg.
///
/// It is a marker only. The coordinator transaction manager is the sole owner; a
/// worker never resolves, extends, or commits anything from this value.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HiveTransactionHandle {
    auto_commit: bool,
    uuid: [u8; 16],
}

impl HiveTransactionHandle {
    pub const fn new(auto_commit: bool, uuid: [u8; 16]) -> Self {
        Self { auto_commit, uuid }
    }

    pub const fn auto_commit(&self) -> bool {
        self.auto_commit
    }

    pub const fn uuid(&self) -> &[u8; 16] {
        &self.uuid
    }

    pub fn to_proto(&self) -> dto::HiveTransactionHandle {
        dto::HiveTransactionHandle {
            auto_commit: self.auto_commit,
            uuid: self.uuid.to_vec(),
        }
    }

    pub fn from_proto(raw: &dto::HiveTransactionHandle) -> Result<Self, ConnectorError> {
        let uuid: [u8; 16] = raw
            .uuid
            .as_slice()
            .try_into()
            .map_err(|_| invalid("iceberg transaction handle uuid must be exactly 16 bytes"))?;
        Ok(Self::new(raw.auto_commit, uuid))
    }
}

impl ConnectorTransactionHandle for HiveTransactionHandle {}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc as StdArc;

    use novarocks_connector_api::connector::read_stack::Assignment;
    use novarocks_connector_types::{ConnectorValue, ConnectorValueType, Range, ValueSet};

    use crate::iceberg::spec::{NestedField, PrimitiveType, Type};

    use super::*;

    pub(in crate::typed_read) fn partitioned_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                StdArc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                StdArc::new(NestedField::optional(
                    2,
                    "region",
                    Type::Primitive(PrimitiveType::String),
                )),
                StdArc::new(NestedField::optional(
                    3,
                    "amount",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .expect("valid iceberg schema")
    }

    pub(in crate::typed_read) fn identity_partition_spec(schema: &Schema) -> PartitionSpec {
        PartitionSpec::builder(StdArc::new(schema.clone()))
            .with_spec_id(7)
            .add_partition_field("region", "region", Transform::Identity)
            .expect("partition field")
            .build()
            .expect("partition spec")
    }

    pub(in crate::typed_read) fn table_handle_params(
        schema: &Schema,
        spec: Option<&PartitionSpec>,
    ) -> IcebergTableHandleParams {
        let mut partition_spec_jsons = BTreeMap::new();
        let mut spec_id = None;
        if let Some(spec) = spec {
            partition_spec_jsons.insert(
                spec.spec_id(),
                serde_json::to_string(spec).expect("partition spec json"),
            );
            spec_id = Some(spec.spec_id());
        }
        IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
            snapshot_id: Some(11),
            read_domain: Some(crate::delete_semantics::test_read_domain(
                schema,
                &spec.cloned().into_iter().collect::<Vec<_>>(),
                11,
            )),
            table_schema_json: serde_json::to_string(schema).expect("schema json"),
            spec_id,
            partition_spec_jsons,
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: BTreeSet::new(),
            name_mapping_json: None,
            table_location: "s3://warehouse/db/t".to_string(),
            storage_properties: BTreeMap::new(),
            pinned_data_files: None,
        }
    }

    pub(in crate::typed_read) fn partitioned_handle() -> IcebergTableHandle {
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);
        IcebergTableHandle::try_new(table_handle_params(&schema, Some(&spec))).expect("handle")
    }

    fn long_domain(value: i64) -> Domain {
        Domain::new(
            ValueSet::of_values(
                ConnectorValueType::BigInt,
                vec![ConnectorValue::BigInt(value)],
            )
            .expect("value set"),
            false,
        )
    }

    fn string_domain(value: &str) -> Domain {
        Domain::new(
            ValueSet::of_values(
                ConnectorValueType::Varchar,
                vec![ConnectorValue::Varchar(StdArc::from(value))],
            )
            .expect("value set"),
            false,
        )
    }

    #[test]
    fn a_table_handle_carries_exactly_the_worker_visible_facts() {
        let handle = partitioned_handle();
        assert_eq!(handle.schema_table_name().schema_name(), "db");
        assert_eq!(handle.schema_table_name().table_name(), "t");
        assert_eq!(handle.snapshot_id(), Some(11));
        assert_eq!(handle.spec_id(), Some(7));
        assert_eq!(handle.format_version(), 2);
        assert_eq!(handle.table_location(), "s3://warehouse/db/t");
        assert!(handle.name_mapping_json().is_none());
        assert!(handle.limit().is_none());
        assert!(handle.projected_columns().is_empty());
        assert!(handle.storage_properties().is_empty());
        assert!(handle.parse_table_schema().is_ok());
        assert!(handle.parse_partition_spec(7).is_ok());
        assert!(handle.parse_partition_spec(8).is_err());
    }

    #[test]
    fn a_table_handle_rejects_inconsistent_frozen_facts() {
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);

        let mut params = table_handle_params(&schema, Some(&spec));
        params.format_version = 4;
        assert!(IcebergTableHandle::try_new(params).is_err());

        let mut params = table_handle_params(&schema, Some(&spec));
        params.table_schema_json = "not json".to_string();
        assert!(IcebergTableHandle::try_new(params).is_err());

        let mut params = table_handle_params(&schema, Some(&spec));
        params.table_location = String::new();
        assert!(IcebergTableHandle::try_new(params).is_err());

        let mut params = table_handle_params(&schema, Some(&spec));
        params.spec_id = Some(9);
        assert!(IcebergTableHandle::try_new(params).is_err());

        let mut params = table_handle_params(&schema, Some(&spec));
        params.partition_spec_jsons = BTreeMap::from([(
            9,
            serde_json::to_string(&spec).expect("partition spec json"),
        )]);
        params.spec_id = Some(9);
        assert!(IcebergTableHandle::try_new(params).is_err());
    }

    #[test]
    fn scan_policy_checks_residual_sources_per_occurrence() {
        let schema = partitioned_schema();
        let table = partitioned_handle();
        let id = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
        let region = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
        let failure = table.validate_partition_filter(&[&id]).unwrap_err();
        assert_eq!(
            failure.public_failure_detail(),
            Some("Filter required for db.t on at least one of the partition columns: region")
        );
        table.validate_partition_filter(&[&region]).unwrap();
        assert!(table.validate_partition_filter(&[]).is_err());
        let no_spec = IcebergTableHandle::try_new(table_handle_params(&schema, None)).unwrap();
        no_spec.validate_partition_filter(&[]).unwrap();
    }

    #[test]
    fn apply_filter_enforces_identity_partitions_and_keeps_the_rest() {
        let schema = partitioned_schema();
        let handle = partitioned_handle();
        let region = IcebergColumnHandle::base_column_of(&schema, 2).expect("region");
        let amount = IcebergColumnHandle::base_column_of(&schema, 3).expect("amount");

        let summary = TupleDomain::with_column_domains(BTreeMap::from([
            (region.clone(), string_domain("emea")),
            (amount.clone(), long_domain(5)),
        ]))
        .expect("summary");
        let result = handle
            .apply_filter(&Constraint::of_summary(summary))
            .expect("apply filter");

        let pushed = result.handle();
        assert_eq!(
            pushed.enforced_predicate().columns().collect::<Vec<_>>(),
            vec![&region]
        );
        assert_eq!(
            pushed.unenforced_predicate().columns().collect::<Vec<_>>(),
            vec![&amount]
        );
        // Only the unenforced half stays with the engine.
        assert_eq!(
            result.remaining_filter().columns().collect::<Vec<_>>(),
            vec![&amount]
        );
        assert!(result.remaining_expression().is_none());
    }

    #[test]
    fn apply_filter_leaves_nested_and_unprovable_columns_with_the_engine() {
        let schema = super::super::column_handle::tests::nested_schema();
        let mut params = table_handle_params(&schema, None);
        params.table_schema_json = serde_json::to_string(&schema).expect("schema json");
        let handle = IcebergTableHandle::try_new(params).expect("handle");

        let info = IcebergColumnHandle::base_column_of(&schema, 2).expect("info");
        let city = info.dereference(&[3]).expect("dereference");
        let summary = TupleDomain::with_column_domains(BTreeMap::from([
            (city.clone(), string_domain("paris")),
            (info.clone(), string_domain("ignored")),
        ]))
        .expect("summary");

        let result = handle
            .apply_filter(&Constraint::of_summary(summary))
            .expect("apply filter");
        assert!(result.handle().enforced_predicate().is_all());
        assert!(result.handle().unenforced_predicate().is_all());
        let remaining = result.remaining_filter().columns().collect::<Vec<_>>();
        assert_eq!(remaining, vec![&info, &city]);
    }

    #[test]
    fn fixed_storage_keeps_varbinary_comparisons_in_the_engine() {
        use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
        use novarocks_connector_types::ConnectorValue;

        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "key",
                Type::Primitive(PrimitiveType::Fixed(4)),
            ))])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("key", "key_partition", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let handle =
            IcebergTableHandle::try_new(table_handle_params(&schema, Some(&spec))).unwrap();
        let column = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
        let domain = Domain::single_value(ConnectorValue::Varbinary(Arc::from([1, 2, 3]))).unwrap();
        let summary = TupleDomain::with_column_domains(BTreeMap::from([(column, domain)])).unwrap();
        let result = handle
            .apply_filter(&Constraint::of_summary(summary.clone()))
            .unwrap();
        assert!(result.handle().enforced_predicate().is_all());
        assert!(result.handle().unenforced_predicate().is_all());
        assert_eq!(result.remaining_filter(), &summary);
    }

    #[test]
    fn apply_filter_on_an_unsatisfiable_summary_prunes_everything() {
        let handle = partitioned_handle();
        let result = handle
            .apply_filter(&Constraint::of_summary(TupleDomain::none()))
            .expect("apply filter");
        assert!(result.handle().enforced_predicate().is_none());
        assert!(result.remaining_filter().is_all());
    }

    #[test]
    fn apply_filter_keeps_an_unproven_expression_as_the_residual() {
        let schema = partitioned_schema();
        let handle = partitioned_handle();
        let amount = IcebergColumnHandle::base_column_of(&schema, 3).expect("amount");
        let expression = ConnectorExpression::Call {
            function: novarocks_connector_types::ConnectorFunctionName::try_new("starts_with")
                .expect("function"),
            value_type: ConnectorValueType::Boolean,
            arguments: vec![ConnectorExpression::Variable {
                name: StdArc::from("v0"),
                value_type: ConnectorValueType::Varchar,
            }],
        };
        let constraint = Constraint::try_new(
            TupleDomain::all(),
            expression.clone(),
            BTreeMap::from([(StdArc::from("v0"), amount)]),
        )
        .expect("constraint");

        let result = handle.apply_filter(&constraint).expect("apply filter");
        assert_eq!(result.remaining_expression(), Some(&expression));
    }

    #[test]
    fn projection_keeps_nested_variant_in_the_selected_base() {
        use crate::iceberg::spec::{
            ListType, MapType, NestedField, PrimitiveType, StructType, Type, VariantType,
        };
        for (data_type, suffix) in [
            (
                Type::Struct(StructType::new(vec![
                    NestedField::optional(3, "leaf", Type::Variant(VariantType)).into(),
                ])),
                ".leaf",
            ),
            (
                Type::List(ListType::new(
                    NestedField::list_element(3, Type::Variant(VariantType), false).into(),
                )),
                ".element",
            ),
            (
                Type::Map(MapType::optional(
                    3,
                    Type::Primitive(PrimitiveType::String),
                    4,
                    Type::Variant(VariantType),
                )),
                ".value",
            ),
        ] {
            let schema = Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "safe", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "payload", data_type).into(),
                ])
                .build()
                .unwrap();
            let mut params = table_handle_params(&schema, None);
            params.format_version = 3;
            let handle = IcebergTableHandle::try_new(params).unwrap();
            let safe = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
            handle
                .apply_projection(
                    &OrderedAssignments::try_new(vec![
                        Assignment::try_new("safe", safe, ConnectorValueType::BigInt).unwrap(),
                    ])
                    .unwrap(),
                )
                .unwrap();
            let nested = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
            let result = handle.apply_projection(
                &OrderedAssignments::try_new(vec![
                    Assignment::try_new("nested", nested, ConnectorValueType::NonComparable)
                        .unwrap(),
                ])
                .unwrap(),
            );
            let projection = result.unwrap_or_else(|error| panic!("payload{suffix}: {error}"));
            assert_eq!(projection.projections().len(), 1);
        }
    }

    #[test]
    fn apply_projection_records_a_set_and_never_reorders_output() {
        let schema = partitioned_schema();
        let handle = partitioned_handle();
        let amount = IcebergColumnHandle::base_column_of(&schema, 3).expect("amount");
        let id = IcebergColumnHandle::base_column_of(&schema, 1).expect("id");

        let assignments = OrderedAssignments::try_new(vec![
            Assignment::try_new("v_amount", amount.clone(), ConnectorValueType::BigInt)
                .expect("assignment"),
            Assignment::try_new("v_id", id.clone(), ConnectorValueType::BigInt)
                .expect("assignment"),
        ])
        .expect("assignments");

        let result = handle.apply_projection(&assignments).expect("projection");
        // Output order is the assignment order, not the field-id order.
        assert_eq!(result.assignments().as_slice()[0].column(), &amount);
        assert_eq!(result.assignments().as_slice()[1].column(), &id);
        // The handle records only the set, in canonical field-id order.
        assert_eq!(
            result
                .handle()
                .projected_columns()
                .iter()
                .collect::<Vec<_>>(),
            vec![&id, &amount]
        );
        assert_eq!(result.projections().len(), 2);
    }

    #[test]
    fn apply_limit_only_guarantees_the_zero_row_case_and_never_widens() {
        let handle = partitioned_handle();
        let limited = handle.apply_limit(10).expect("limit");
        assert_eq!(limited.handle().limit(), Some(10));
        assert!(!limited.limit_guaranteed());

        let narrowed = limited.handle().apply_limit(100).expect("limit");
        assert_eq!(narrowed.handle().limit(), Some(10));

        let zero = handle.apply_limit(0).expect("limit");
        assert_eq!(zero.handle().limit(), Some(0));
        assert!(zero.limit_guaranteed());
    }

    #[test]
    fn table_handles_round_trip_through_the_private_wire_value() {
        let schema = partitioned_schema();
        let handle = partitioned_handle();
        let region = IcebergColumnHandle::base_column_of(&schema, 2).expect("region");
        let handle = handle
            .apply_filter(&Constraint::of_summary(
                TupleDomain::with_column_domains(BTreeMap::from([(
                    region.clone(),
                    string_domain("emea"),
                )]))
                .expect("summary"),
            ))
            .expect("apply filter")
            .into_handle();
        let handle = handle.apply_limit(4).expect("limit").into_handle();

        let encoded = handle.to_proto();
        let decoded = IcebergTableHandle::from_proto(&encoded).expect("decoded handle");
        assert_eq!(decoded, handle);
    }

    #[test]
    fn ordinary_scan_purpose_survives_negotiation_but_never_enters_wire() {
        fn negotiate(handle: IcebergTableHandle) -> IcebergTableHandle {
            let schema = partitioned_schema();
            let region = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
            let constraint = Constraint::of_summary(
                TupleDomain::with_column_domains(BTreeMap::from([(
                    region.clone(),
                    string_domain("emea"),
                )]))
                .unwrap(),
            );
            let assignments = OrderedAssignments::try_new(vec![
                Assignment::try_new("region", region, ConnectorValueType::Varchar).unwrap(),
            ])
            .unwrap();
            handle
                .apply_filter(&constraint)
                .unwrap()
                .into_handle()
                .apply_projection(&assignments)
                .unwrap()
                .into_handle()
                .apply_limit(4)
                .unwrap()
                .into_handle()
        }

        let complete = negotiate(partitioned_handle());
        let ordinary = negotiate(partitioned_handle().with_static_manifest_pruning());
        let full = negotiate(
            partitioned_handle()
                .with_read_purpose(ConnectorReadRelationPurpose::OrdinaryFullTableScan),
        );
        assert!(!complete.ordinary_table_query());
        assert!(ordinary.ordinary_table_query());
        assert!(full.ordinary_table_query());
        assert!(!full.allows_static_manifest_pruning());
        assert!(!complete.allows_static_manifest_pruning());
        assert!(ordinary.allows_static_manifest_pruning());
        assert!(ordinary.clone().allows_static_manifest_pruning());
        assert_eq!(complete.to_proto(), ordinary.to_proto());
        let reconstructed = IcebergTableHandle::from_proto(&ordinary.to_proto()).unwrap();
        assert!(!reconstructed.allows_static_manifest_pruning());
        assert_eq!(complete, reconstructed);
    }

    #[test]
    fn empty_table_freezes_mutation_partition_without_a_snapshot() {
        use crate::iceberg::spec::StructType;
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);
        let partition = spec.partition_type(&schema).unwrap();
        let mut parameters = table_handle_params(&schema, Some(&spec));
        parameters.snapshot_id = None;
        parameters.read_domain = None;
        let handle = IcebergTableHandle::try_new(parameters).unwrap();
        assert!(
            handle
                .clone()
                .with_mutation_partition_type(Some(
                    serde_json::to_string(&StructType::new(vec![])).unwrap()
                ))
                .is_err(),
            "empty E does not erase the historical spec inventory"
        );
        let handle = handle
            .with_mutation_partition_type(Some(serde_json::to_string(&partition).unwrap()))
            .unwrap();
        let decoded = IcebergTableHandle::from_proto(&handle.to_proto()).unwrap();
        assert_eq!(decoded, handle);
        assert_eq!(
            decoded
                .mutation_metadata()
                .unwrap()
                .unwrap()
                .partition_type(),
            &partition
        );
    }

    #[test]
    fn a_transaction_handle_round_trips_and_rejects_a_short_uuid() {
        let transaction = HiveTransactionHandle::new(true, [7_u8; 16]);
        let encoded = transaction.to_proto();
        assert_eq!(
            HiveTransactionHandle::from_proto(&encoded).expect("decoded"),
            transaction
        );
        assert!(
            HiveTransactionHandle::from_proto(&dto::HiveTransactionHandle {
                auto_commit: false,
                uuid: vec![1, 2, 3],
            })
            .is_err()
        );
    }

    #[test]
    fn a_pinned_file_set_round_trips_and_refuses_narrowing() {
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);
        let mut params = table_handle_params(&schema, Some(&spec));
        params.pinned_data_files = Some(
            IcebergPinnedDataFileSet::try_new(["s3://w/db/t/b.parquet", "s3://w/db/t/a.parquet"])
                .expect("pinned file set"),
        );
        let handle = IcebergTableHandle::try_new(params).expect("handle");

        let pinned = handle.pinned_data_files().expect("pinned file set");
        assert_eq!(pinned.len(), 2);
        assert!(pinned.contains("s3://w/db/t/a.parquet"));
        assert!(!pinned.contains("s3://w/db/t/c.parquet"));
        assert!(!handle.accepts_pushdown());
        // The set travels in one canonical order, so the same pinned read is
        // never two different reads on the wire.
        assert_eq!(
            handle.to_proto().pinned_data_files.expect("wire set").paths,
            vec![
                "s3://w/db/t/a.parquet".to_string(),
                "s3://w/db/t/b.parquet".to_string()
            ]
        );

        let encoded = handle.to_proto();
        assert_eq!(
            IcebergTableHandle::from_proto(&encoded).expect("decoded"),
            handle
        );
        // A projection is not a narrowing of the file set, so it survives it.
        let projected = handle
            .apply_projection(
                &OrderedAssignments::try_new(vec![
                    Assignment::try_new(
                        "v_id",
                        IcebergColumnHandle::base_column_of(&schema, 1).expect("id"),
                        ConnectorValueType::BigInt,
                    )
                    .expect("assignment"),
                ])
                .expect("assignments"),
            )
            .expect("projection")
            .into_handle();
        assert_eq!(projected.pinned_data_files(), handle.pinned_data_files());
    }

    #[test]
    fn a_pinned_file_set_rejects_a_snapshotless_relation_and_a_repeated_path() {
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);
        let mut params = table_handle_params(&schema, Some(&spec));
        params.snapshot_id = None;
        params.read_domain = None;
        params.pinned_data_files =
            Some(IcebergPinnedDataFileSet::try_new(["s3://w/db/t/a.parquet"]).expect("set"));
        assert!(IcebergTableHandle::try_new(params).is_err());

        assert!(
            IcebergPinnedDataFileSet::try_new([
                "s3://w/db/t/a.parquet".to_string(),
                "s3://w/db/t/a.parquet".to_string(),
            ])
            .is_err()
        );
        assert!(IcebergPinnedDataFileSet::try_new([String::new()]).is_err());
        // An empty pin is a legal read of no rows, not an absent restriction.
        assert!(
            IcebergPinnedDataFileSet::try_new(Vec::<String>::new())
                .expect("empty set")
                .is_empty()
        );
    }

    #[test]
    fn pinned_domain_is_required_and_cannot_change_snapshot_or_scope() {
        let schema = partitioned_schema();
        let spec = identity_partition_spec(&schema);
        let coherent = table_handle_params(&schema, Some(&spec));
        let handle = IcebergTableHandle::try_new(coherent.clone()).unwrap();
        let decoded = IcebergTableHandle::from_proto(&handle.to_proto()).unwrap();
        assert_eq!(decoded.read_domain(), handle.read_domain());

        let mut missing = coherent.clone();
        missing.read_domain = None;
        assert!(IcebergTableHandle::try_new(missing).is_err());
        let mut other_snapshot = coherent.clone();
        other_snapshot.read_domain = Some(crate::delete_semantics::test_read_domain(
            &schema,
            std::slice::from_ref(&spec),
            12,
        ));
        assert!(IcebergTableHandle::try_new(other_snapshot).is_err());
        let mut other_scope = coherent;
        other_scope.read_domain = Some(crate::delete_semantics::test_read_domain(&schema, &[], 11));
        assert!(IcebergTableHandle::try_new(other_scope).is_err());
    }

    #[test]
    fn a_bare_range_domain_still_pushes_as_unenforced() {
        let schema = partitioned_schema();
        let handle = partitioned_handle();
        let amount = IcebergColumnHandle::base_column_of(&schema, 3).expect("amount");
        let domain = Domain::new(
            ValueSet::of_ranges(
                ConnectorValueType::BigInt,
                vec![
                    Range::try_new(
                        ConnectorValueType::BigInt,
                        novarocks_connector_types::Bound::Inclusive(ConnectorValue::BigInt(10)),
                        novarocks_connector_types::Bound::Unbounded,
                    )
                    .expect("range"),
                ],
            )
            .expect("value set"),
            false,
        );
        let result = handle
            .apply_filter(&Constraint::of_summary(
                TupleDomain::with_column_domains(BTreeMap::from([(amount.clone(), domain)]))
                    .expect("summary"),
            ))
            .expect("apply filter");
        assert!(
            result
                .handle()
                .unenforced_predicate()
                .domain_for(&amount)
                .is_some()
        );
        assert!(result.remaining_filter().domain_for(&amount).is_some());
    }

    #[test]
    fn split_pruning_combines_the_negotiated_and_original_temporal_bounds() {
        use novarocks_connector_types::Bound;
        use novarocks_scalar_types::{
            TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        };

        let schema = Schema::builder()
            .with_fields(vec![StdArc::new(NestedField::optional(
                17,
                "instant",
                Type::Primitive(PrimitiveType::Timestamp),
            ))])
            .build()
            .unwrap();
        let column = IcebergColumnHandle::base_column_of(&schema, 17).unwrap();
        let handle = IcebergTableHandle::try_new(table_handle_params(&schema, None)).unwrap();
        let data_type = TemporalType::Timestamp(TemporalPrecision::new(7).unwrap());
        let value_type = ConnectorValueType::Temporal(data_type);
        let bound = ConnectorValue::Temporal {
            data_type,
            value: TemporalValue::Timestamp(TemporalMicros::from_picos(-1_100_000).unwrap()),
        };
        let values = ValueSet::of_ranges(
            value_type,
            vec![Range::try_new(value_type, Bound::Unbounded, Bound::Exclusive(bound)).unwrap()],
        )
        .unwrap();
        let offer = TupleDomain::with_column_domains(BTreeMap::from([(
            column.clone(),
            Domain::new(values, false),
        )]))
        .unwrap();

        let negotiated = handle
            .apply_filter(&Constraint::of_summary(offer.clone()))
            .unwrap();
        assert_eq!(negotiated.remaining_filter(), &offer);
        assert!(negotiated.handle().enforced_predicate().is_all());
        let combined = negotiated
            .handle()
            .split_pruning_predicate(&offer, Some(&schema))
            .unwrap();
        assert_eq!(combined, *negotiated.handle().unenforced_predicate());
        let result = combined.domain_for(&column).unwrap();
        assert!(
            result
                .values()
                .contains_value(&ConnectorValue::TimestampMicros(-2))
                .unwrap()
        );
        assert!(
            !result
                .values()
                .contains_value(&ConnectorValue::TimestampMicros(-1))
                .unwrap()
        );
    }

    #[test]
    fn scalar_integer_table_payload_and_projection_keep_exact_field_authority() {
        use crate::scalar_integer_domain::ScalarIntegerDomain;
        let schema = Schema::builder()
            .with_fields(vec![StdArc::new(NestedField::optional(
                17,
                "tiny",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .unwrap();
        let domains = BTreeMap::from([(17, ScalarIntegerDomain::Int8)]);
        let handle = IcebergTableHandle::try_new(table_handle_params(&schema, None))
            .unwrap()
            .with_scalar_integer_domains(domains.clone())
            .unwrap();
        let column = IcebergColumnHandle::base_column_of(&schema, 17)
            .unwrap()
            .with_scalar_integer_domain(Some(ScalarIntegerDomain::Int8))
            .unwrap();
        let projected = handle
            .apply_projection(
                &OrderedAssignments::try_new(vec![
                    Assignment::try_new("tiny", column.clone(), ConnectorValueType::TinyInt)
                        .unwrap(),
                ])
                .unwrap(),
            )
            .unwrap()
            .into_handle();
        let decoded = IcebergTableHandle::from_proto(&projected.to_proto()).unwrap();
        assert_eq!(decoded, projected);
        assert_eq!(decoded.scalar_integer_domains(), &domains);
        let storage = IcebergColumnHandle::base_column_of(&schema, 17).unwrap();
        assert!(
            handle
                .apply_projection(
                    &OrderedAssignments::try_new(vec![
                        Assignment::try_new("tiny", storage, ConnectorValueType::Integer).unwrap()
                    ])
                    .unwrap()
                )
                .is_err()
        );
        let mut raw = projected.to_proto();
        raw.scalar_integer_domains
            .insert(99, "smallint".to_string());
        assert!(IcebergTableHandle::from_proto(&raw).is_err());
    }
}
