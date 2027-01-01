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

//! The frozen connector reads a compiled package carries.
//!
//! A package states each scan's read as one complete frozen value: the
//! connector relation and columns the plan addresses, the assignments and
//! predicate responsibilities the freeze negotiated, and the public facts the
//! connector published when it froze the read. The plan holds the first; the
//! freeze kept the rest, keyed by the scan occurrence it froze. This joins the
//! two and defaults nothing: every value comes from exactly one of them, and a
//! value neither holds is a refusal.
//!
//! What it authors is checked twice more by owners that do not trust it: the
//! package validator compares the read against the physical scan, and the
//! connector's pure compiler compares it against the private relation the
//! connector froze.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle;
use novarocks_connector_types::{
    Bound, ConnectorReadDistribution, ConnectorReadMetadataKind, ConnectorReadOrderingKey,
    ConnectorReadProperties, ConnectorReadPublicFacts, ConnectorReadRelationRecipeDraft,
    ConnectorReadStaticFacts, ConnectorValue, ConnectorValueType, Domain, FrozenConnectorRead,
    FrozenConnectorScan, Range, ScanColumnId, ScanPredicate, StaticScanAssignment,
    StaticScanDynamicFilter, TupleDomain, ValueSet,
};
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, NodeKind, PhysicalNode, PhysicalPlan, Relation, RuntimeFilterId,
    ValueId,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use novarocks_connector_api::connector::read_stack::{
    ConnectorReadConstraint, ConnectorReadPublicSchema, runtime::ConnectorReadAssignment,
};
use novarocks_connector_types::{ConnectorError, ConnectorExpression};
use novarocks_coordination::RuntimeSplitPlacement;
use novarocks_physical_plan::ConnectorColumnReference;
use novarocks_sql::compiler::ConnectorReadColumnNeed;
/// The connector-side half of one scan's wire form.
///
/// These values exist only while a read is being negotiated: the assignments
/// name connector columns, and the two domains are what the connector said it
/// would and would not enforce. Nothing downstream can recover them from the
/// plan, so they are kept from the moment the read stops being negotiable.
#[derive(Clone)]
pub struct FrozenReadEncoding {
    pub allow_dynamic_filters: bool,
    /// Qualified display identity of the original admitted relation or table function.
    pub detail_relation: Option<Box<str>>,
    /// Each connector column this read projects, paired with how the request
    /// named it. The plan addresses these columns by connector reference; what
    /// a column is *called* is SQL-local and survives only here, so the pairing
    /// is kept rather than the two halves separately - matching them again by
    /// position later is how a rename becomes a mislabelled column.
    pub columns: Box<[(ConnectorColumnReference, ConnectorReadColumnNeed)]>,
    pub assignments: Vec<ConnectorReadAssignment>,
    /// The constraint the connector was offered.
    ///
    /// Splits are enumerated against what was offered, not against what the
    /// connector took on: a connector that declined still prunes by whatever it
    /// can, and handing it less than it was asked about would enumerate more
    /// work than the query needs.
    pub offered_constraint: ConnectorReadConstraint,
    /// The share of the enumerated splits that each sample keeps.
    pub split_samples: Box<[f64]>,
    /// The session this read was negotiated under, with the properties the
    /// statement set for its catalog. Its splits open under the same one.
    pub session: novarocks_connector_api::connector::read_stack::ConnectorSession,
    /// What the connector guarantees. The engine may stop evaluating it.
    pub enforced_predicate: TupleDomain<ConnectorReadColumnHandle>,
    /// What the reader must still apply itself.
    pub unenforced_predicate: TupleDomain<ConnectorReadColumnHandle>,
    pub remaining_expression: Option<ConnectorExpression>,
    pub placement: RuntimeSplitPlacement,
    /// The connector's own static facts, exactly as it froze them.
    ///
    /// The physical contract and compiled program retain the connector's own
    /// distribution. Work-unit hints remain separate coordinator scheduling facts.
    pub static_facts: ConnectorReadStaticFacts<ConnectorReadColumnHandle>,
    /// The public fields of the assignment columns, one per assignment in
    /// assignment order, as the connector that owns them published them; or
    /// why it would not.
    ///
    /// Only a compiled program carries these fields, and a connector may
    /// decline to publish them for a relation family it does not program.
    /// The refusal is kept rather than raised here so the compiled-package
    /// owner reports the connector's own reason.
    pub public_schema: Result<ConnectorReadPublicSchema, ConnectorError>,
}
use novarocks_plan_codec::physical_package_v2::PackageFreezeError;

/// Every scan's complete frozen read, keyed by the occurrence the plan's scan
/// names.
///
/// Each scan of the plan must find the freeze of its occurrence, and each
/// freeze must belong to exactly one scan; either miss is a pairing defect,
/// refused rather than skipped.
pub fn author_frozen_reads(
    plan: &PhysicalPlan,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    control: &dyn PureCompileControl,
) -> Result<BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>, PackageFreezeError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)
        .map_err(PackageFreezeError::Control)?;
    let result = author_all(plan, encodings, &mut work);
    // A primary interruption is final; an ordinary refusal still observes its
    // completed tail before it is reported.
    if matches!(&result, Err(PackageFreezeError::Control(_))) {
        return result;
    }
    work.finish().map_err(PackageFreezeError::Control)?;
    result
}

fn author_all(
    plan: &PhysicalPlan,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>, PackageFreezeError> {
    // Collect in the plan's filter order. Resolve each group only when
    // authoring its original scan so that a conflict cannot mask an earlier
    // malformed read.
    let mut by_scan = BTreeMap::<_, Vec<_>>::new();
    for filter in plan.runtime_filters().values() {
        work.step().map_err(PackageFreezeError::Control)?;
        for consumer in &filter.consumers {
            work.step().map_err(PackageFreezeError::Control)?;
            if consumer.constrains_connector_scan_value() {
                let endpoint = &consumer.endpoint;
                by_scan
                    .entry((endpoint.fragment, endpoint.node))
                    .or_default()
                    .push((filter.id, endpoint.values.as_ref()));
            }
        }
    }
    let mut reads = BTreeMap::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            work.step().map_err(PackageFreezeError::Control)?;
            let NodeKind::Scan { occurrence, .. } = &node.kind else {
                continue;
            };
            let encoding = encodings.get(occurrence).ok_or_else(|| {
                PackageFreezeError::Facts(format!(
                    "scan node {} reads connector occurrence {} with no frozen read",
                    node.id.get(),
                    occurrence.get()
                ))
            })?;
            let filters = by_scan
                .get(&(fragment.id(), node.id))
                .map(Vec::as_slice)
                .unwrap_or_default();
            let read = author_read(filters, node, encoding, work)?;
            if reads.insert(*occurrence, read).is_some() {
                return Err(PackageFreezeError::Facts(format!(
                    "connector read occurrence {} is scanned by more than one node",
                    occurrence.get()
                )));
            }
        }
    }
    if let Some(unscanned) = encodings
        .keys()
        .find(|occurrence| !reads.contains_key(occurrence))
    {
        return Err(PackageFreezeError::Facts(format!(
            "frozen connector read occurrence {} is scanned by no node",
            unscanned.get()
        )));
    }
    Ok(reads)
}

// Design: ADR-0375 (docs/adr/ADR-0375-share-scan-payloads-and-freeze-predicates-by-use.md)
/// One scan's complete frozen read.
fn author_read(
    filters: &[(RuntimeFilterId, &[ValueId])],
    node: &PhysicalNode,
    encoding: &FrozenReadEncoding,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FrozenConnectorRead, PackageFreezeError> {
    let NodeKind::Scan {
        relation,
        connector_outputs,
        ..
    } = &node.kind
    else {
        return Err(PackageFreezeError::Facts(format!(
            "node {} authors a frozen read but is not a scan",
            node.id.get()
        )));
    };
    let scan = node.id.get();
    let refused = |detail: String| PackageFreezeError::Read(format!("scan node {scan}: {detail}"));

    // The plan's relation columns and the freeze's assignments are the same
    // request ordinals, paired once at freeze. Re-pair them here only to prove
    // nothing reordered either side since.
    let fields = relation.schema();
    if fields.len() != encoding.assignments.len()
        || fields.len() != encoding.columns.len()
        || fields.len() != connector_outputs.len()
    {
        return Err(refused(format!(
            "relation has {} columns but the freeze assigned {} of {} named columns and the \
             scan produces {}",
            fields.len(),
            encoding.assignments.len(),
            encoding.columns.len(),
            connector_outputs.len()
        )));
    }
    for (ordinal, (field, (frozen, _))) in fields.iter().zip(encoding.columns.iter()).enumerate() {
        work.step().map_err(PackageFreezeError::Control)?;
        if field.column != *frozen || connector_outputs[ordinal].0 != *frozen {
            return Err(refused(format!(
                "relation column {ordinal} is not the connector column its freeze assigned"
            )));
        }
    }
    // The recipe draft is exactly what the plan addresses: the package
    // validator compares it field by field with the relation.
    let read = relation.read();
    let recipe = ConnectorReadRelationRecipeDraft::try_new(
        read.binding.clone(),
        read.relation.clone(),
        fields
            .iter()
            .map(|field| field.column.column_payload.clone())
            .collect(),
    )
    .map_err(|error| refused(format!("relation recipe: {error}")))?;

    // A connector column assigned more than once is one column: each predicate
    // about it is stated once, at the first ordinal that assigns it, which
    // every later ordinal reads the same values as.
    let mut ordinals = BTreeMap::<&ConnectorReadColumnHandle, ScanColumnId>::new();
    let mut assignments = Vec::with_capacity(encoding.assignments.len());
    for (ordinal, assignment) in encoding.assignments.iter().enumerate() {
        work.step().map_err(PackageFreezeError::Control)?;
        ordinals
            .entry(assignment.column())
            .or_insert(ScanColumnId::new(ordinal));
        assignments.push(StaticScanAssignment::new(
            Arc::from(assignment.variable()),
            assignment.value_type(),
        ));
    }
    let enforced = scan_domain(&encoding.enforced_predicate, &ordinals, Some(&assignments))
        .map_err(|detail| refused(format!("enforced predicate {detail}")))?;
    let unenforced = scan_domain(&encoding.unenforced_predicate, &ordinals, None)
        .map_err(|detail| refused(format!("unenforced predicate {detail}")))?;
    let dynamic_filters =
        scan_dynamic_filters(filters, connector_outputs, encoding).map_err(refused)?;
    let frozen_scan = FrozenConnectorScan::try_new(
        recipe,
        assignments,
        // Workers bind columns by ordinal and type. The original domains stay
        // in FrozenReadEncoding for planning and split enumeration.
        ScanPredicate::bindings(&enforced),
        ScanPredicate::bindings(&unenforced),
        encoding.remaining_expression.clone(),
        dynamic_filters,
    )
    .map_err(|error| refused(error.to_string()))?
    .with_dynamic_filter_pushdown(encoding.allow_dynamic_filters);

    // The public facts are the connector's own: its static facts as it froze
    // them and the fields it published, re-addressed by assignment ordinal.
    let schema = encoding.public_schema.as_ref().map_err(|error| {
        refused(format!(
            "the connector published no public read schema: {error}"
        ))
    })?;
    let source = scan_static_facts(&encoding.static_facts, &ordinals)
        .map_err(|detail| refused(format!("connector static facts {detail}")))?;
    let metadata_kind = match relation.as_ref() {
        Relation::Data(_) => None,
        Relation::Metadata(metadata) => Some(
            ConnectorReadMetadataKind::try_new(metadata.kind.as_str())
                .map_err(|error| refused(format!("metadata relation kind: {error}")))?,
        ),
    };
    work.flush().map_err(PackageFreezeError::Control)?;
    let execution = schema
        .execution_schema()
        .ok_or_else(|| refused("the connector published no complete execution schema".into()))?;
    let source_schema = schema
        .source_schema_facts()
        .ok_or_else(|| refused("the connector published no frozen source schema facts".into()))?;
    let public = ConnectorReadPublicFacts::try_new_typed_with_control(
        source,
        metadata_kind,
        execution,
        source_schema,
        work.control(),
    )
    .map_err(|error| match error {
        novarocks_connector_types::PureConnectorCompileError::Control(cause) => {
            PackageFreezeError::Control(cause)
        }
        novarocks_connector_types::PureConnectorCompileError::Connector(error) => {
            refused(format!("public read facts: {error}"))
        }
    })?;
    work.step().map_err(PackageFreezeError::Control)?;
    FrozenConnectorRead::try_new(frozen_scan, public).map_err(|error| refused(error.to_string()))
}

/// One predicate domain, addressed by assignment ordinal instead of connector
/// column. A domain over a column the read does not assign cannot be stated
/// about any ordinal, so it is refused rather than dropped.
pub fn scan_domain(
    domain: &TupleDomain<ConnectorReadColumnHandle>,
    ordinals: &BTreeMap<&ConnectorReadColumnHandle, ScanColumnId>,
    exact_assignments: Option<&[StaticScanAssignment]>,
) -> Result<TupleDomain<ScanColumnId>, String> {
    let Some(domains) = domain.domains() else {
        return Ok(TupleDomain::none());
    };
    let mut by_ordinal = BTreeMap::new();
    for (column, value) in domains {
        let ordinal = ordinals
            .get(column)
            .ok_or_else(|| "names a connector column the read does not assign".to_string())?;
        let exact = exact_assignments
            .and_then(|assignments| assignments.get(ordinal.index()))
            .and_then(|assignment| declared_temporal_domain(value, assignment.value_type()));
        by_ordinal.insert(*ordinal, exact.unwrap_or_else(|| value.clone()));
    }
    TupleDomain::with_column_domains(by_ordinal).map_err(|error| error.to_string())
}

/// Exact temporal offers can carry widened comparison bounds. Retag them
/// only when every endpoint is already a value of the exact assignment
/// declaration. The value and bound kind are unchanged, so membership on
/// the declared column is unchanged. Other mismatches face the original
/// frozen scan gate.
fn declared_temporal_domain(domain: &Domain, declared: ConnectorValueType) -> Option<Domain> {
    let (ConnectorValueType::Temporal(declared_type), ConnectorValueType::Temporal(offered_type)) =
        (declared, domain.value_type())
    else {
        return None;
    };
    if declared_type == offered_type || !declared_type.is_lossless_widening_to(offered_type) {
        return None;
    }
    let literal = |source: &ConnectorValue| -> Option<ConnectorValue> {
        let ConnectorValue::Temporal { data_type, value } = source else {
            return None;
        };
        if *data_type != offered_type {
            return None;
        }
        Some(ConnectorValue::Temporal {
            data_type: declared_type,
            value: value
                .validate(offered_type)
                .ok()?
                .validate(declared_type)
                .ok()?,
        })
    };
    let bound = |bound: &Bound| -> Option<Bound> {
        Some(match bound {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Inclusive(value) => Bound::Inclusive(literal(value)?),
            Bound::Exclusive(value) => Bound::Exclusive(literal(value)?),
        })
    };
    let mut ranges = Vec::with_capacity(domain.values().ranges().len());
    for range in domain.values().ranges() {
        ranges.push(Range::try_new(declared, bound(range.low())?, bound(range.high())?).ok()?);
    }
    Some(Domain::new(
        ValueSet::of_ranges(declared, ranges).ok()?,
        domain.null_allowed(),
    ))
}

/// The connector's own static facts, with every column it names addressed by
/// assignment ordinal. Nothing is adjusted: the distribution is the
/// connector's answer, not the one the freeze stated to the plan.
fn scan_static_facts(
    facts: &ConnectorReadStaticFacts<ConnectorReadColumnHandle>,
    ordinals: &BTreeMap<&ConnectorReadColumnHandle, ScanColumnId>,
) -> Result<ConnectorReadStaticFacts<ScanColumnId>, String> {
    let ordinal = |column: &ConnectorReadColumnHandle| {
        ordinals
            .get(column)
            .copied()
            .ok_or_else(|| "name a connector column the read does not assign".to_string())
    };
    let keys = |keys: &[ConnectorReadColumnHandle]| {
        keys.iter()
            .map(ordinal)
            .collect::<Result<Vec<_>, String>>()
            .map(Arc::<[ScanColumnId]>::from)
    };
    let properties = facts.properties();
    let distribution = match properties.distribution() {
        ConnectorReadDistribution::Unconstrained => ConnectorReadDistribution::Unconstrained,
        ConnectorReadDistribution::Singleton => ConnectorReadDistribution::Singleton,
        ConnectorReadDistribution::RoundRobin => ConnectorReadDistribution::RoundRobin,
        ConnectorReadDistribution::Hash {
            keys: columns,
            partition_space,
            admissible,
            algorithm,
        } => ConnectorReadDistribution::Hash {
            keys: keys(&columns[..])?,
            partition_space: *partition_space,
            admissible: *admissible,
            algorithm: *algorithm,
        },
        ConnectorReadDistribution::BucketShuffle {
            keys: columns,
            partition_space,
            bucket_count,
            hash,
            layout,
            ordinal_domain_evidence,
        } => ConnectorReadDistribution::BucketShuffle {
            keys: keys(&columns[..])?,
            partition_space: *partition_space,
            bucket_count: *bucket_count,
            hash: *hash,
            layout: *layout,
            ordinal_domain_evidence: *ordinal_domain_evidence,
        },
    };
    let ordering = properties
        .ordering()
        .iter()
        .map(|key| {
            Ok(ConnectorReadOrderingKey::new(
                ordinal(key.column())?,
                key.direction(),
                key.null_ordering(),
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let properties = ConnectorReadProperties::try_new(distribution, ordering)
        .map_err(|error| error.to_string())?;
    ConnectorReadStaticFacts::try_new(
        facts.input_version().clone(),
        facts.selection_digest(),
        properties,
        facts.artifact_coverage().clone(),
        facts.coverage_evidence().to_vec(),
    )
    .map_err(|error| error.to_string())
}

/// The runtime filters this scan applies at its source, one per filter, each
/// bound to the assignment that produces the value the filter constrains.
///
/// They come from the plan's own runtime-filter consumers, the same facts the
/// package validator checks them against, not from any wire encoding.
pub fn scan_dynamic_filters(
    filters: &[(RuntimeFilterId, &[ValueId])],
    connector_outputs: &[(novarocks_physical_plan::ConnectorColumnReference, ValueId)],
    encoding: &FrozenReadEncoding,
) -> Result<Vec<StaticScanDynamicFilter>, String> {
    let mut values = BTreeMap::<RuntimeFilterId, BTreeSet<ValueId>>::new();
    for &(filter, columns) in filters {
        let [value] = columns else {
            return Err(format!(
                "runtime filter {} constrains {} values at the scan source",
                filter.get(),
                columns.len()
            ));
        };
        values.entry(filter).or_default().insert(*value);
    }
    values
        .into_iter()
        .map(|(filter, values)| {
            let mut values = values.into_iter();
            let (Some(value), None) = (values.next(), values.next()) else {
                return Err(format!(
                    "runtime filter {} constrains more than one scan value",
                    filter.get()
                ));
            };
            let ordinal = connector_outputs
                .iter()
                .position(|(_, output)| *output == value)
                .ok_or_else(|| {
                    format!(
                        "runtime filter {} constrains a value the scan does not read",
                        filter.get()
                    )
                })?;
            Ok(StaticScanDynamicFilter::new(
                filter.get(),
                Arc::from(encoding.assignments[ordinal].variable()),
            ))
        })
        .collect()
}
