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

//! Process-local Connector access retained by one logical execution.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::package_reads::FrozenReadEncoding;
use novarocks_coordination::manifest::FragmentId;
/// What this role keeps for one frozen read.
///
/// A freeze leaves two things behind that the plan itself must not carry, and
/// they are kept together because they are accounted for together: each belongs
/// to exactly one scan occurrence, each is useless without the plan, and the
/// pairing that proves every scan has a capability proves every scan has its
/// encoding too.
///
/// They are spent differently. The capability is released when the attempt
/// ends. The encoding is read once, when the plan is put on the wire, and dies
/// with the plan version.
pub struct FrozenConnectorReadAccess {
    pub content_target: bool,
    #[cfg(novarocks_dev_controls)]
    pub scan_table: novarocks_connector_api::connector::read_stack::SchemaTableName,
    pub access: ConnectorReadAttemptAccess,
    /// The generation this read was frozen against, held open for as long as
    /// the plan may run. Releasing it earlier would let the connector retire a
    /// generation a frozen read still names.
    pub generation: ConnectorControlPlanningPin,
    pub catalog: CatalogProperties,
    pub encoding: FrozenReadEncoding,
}

use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorReadAttemptAccess};
use novarocks_connector_types::CatalogProperties;

/// Owns access to the immutable scans of one logical execution. Request
/// credentials, identity and open split sources are acquired during preparation.
pub struct LogicalExecutionAccessScope {
    entries: BTreeMap<(FragmentId, i32), Arc<ConnectorAttemptAccessEntry>>,
}

pub type ConnectorAttemptAccessPlan = LogicalExecutionAccessScope;

pub struct ConnectorAttemptAccessEntry {
    pub content_target: bool,
    #[cfg(novarocks_dev_controls)]
    pub scan_table: Option<novarocks_connector_api::connector::read_stack::SchemaTableName>,
    catalog_properties: CatalogProperties,
    planning_pin: ConnectorControlPlanningPin,
    access: ConnectorReadAttemptAccess,
    rewritten_target_binding: Option<novarocks_sql::binding::SqlTableBindingId>,
}

/// The per-attempt access for one completed plan, keyed the way its wire form
/// addresses each scan.
///
/// Nothing is re-derived here. Every scan of the plan already has exactly one
/// frozen read - the pairing the plan was published with says so - and the
/// physical fragment and node identities are the ones the wire carries, so the
/// key is a translation rather than a lookup that could miss.
pub struct FrozenReadCapability {
    pub binding: novarocks_sql::binding::SqlTableBindingId,
    pub access: ConnectorReadAttemptAccess,
    pub generation: ConnectorControlPlanningPin,
    pub catalog: CatalogProperties,
    pub content_target: bool,
    #[cfg(novarocks_dev_controls)]
    pub scan_table: novarocks_connector_api::connector::read_stack::SchemaTableName,
}

/// Proof of the immutable static plan's complete placement validation. The
/// temporary scan indexes leave on the CPU; no extra mapping graph is retained.
pub struct PreparedAttemptAccess {
    _checked: (),
}
impl PreparedAttemptAccess {
    pub fn prepare<A>(
        plan: &novarocks_physical_plan::PhysicalPlan,
        reads: &crate::preparation::FinalPlanRuntimeAccess<A>,
    ) -> Result<Self, String> {
        let mut occurrences = std::collections::BTreeSet::new();
        let mut destinations = std::collections::BTreeSet::new();
        for fragment in plan.fragments().values() {
            for node in fragment.nodes().values() {
                let novarocks_physical_plan::NodeKind::Scan { occurrence, .. } = &node.kind else {
                    continue;
                };
                if reads.get(*occurrence).is_none() {
                    return Err(format!(
                        "completed plan scans connector read occurrence {} with no frozen read",
                        occurrence.get(),
                    ));
                }
                let node_id = i32::try_from(node.id.get()).map_err(|_| {
                    format!("scan node {} exceeds the wire node identity", node.id.get())
                })?;
                let destination = (FragmentId::from(fragment.id().get()), node_id);
                if !destinations.insert(destination) || !occurrences.insert(*occurrence) {
                    return Err("completed plan has duplicate frozen read placement".into());
                }
            }
        }
        if occurrences.len() != reads.len() {
            return Err("completed plan has unused frozen read access".into());
        }
        Ok(Self { _checked: () })
    }

    /// The sealed static-plan caller retains the exact immutable plan and
    /// unchanged access used by prepare. No original capability is moved
    /// until the entire mapping has passed validation.
    pub fn bind(
        self,
        plan: &novarocks_physical_plan::PhysicalPlan,
        mut reads: BTreeMap<
            novarocks_physical_plan::ConnectorReadOccurrenceId,
            FrozenReadCapability,
        >,
    ) -> ConnectorAttemptAccessPlan {
        let mut entries = BTreeMap::new();
        for fragment in plan.fragments().values() {
            for node in fragment.nodes().values() {
                let novarocks_physical_plan::NodeKind::Scan { occurrence, .. } = &node.kind else {
                    continue;
                };
                let FrozenReadCapability {
                    binding,
                    access,
                    generation,
                    catalog,
                    content_target,
                    #[cfg(novarocks_dev_controls)]
                    scan_table,
                } = reads
                    .remove(occurrence)
                    .expect("same original read prepared for this placement");
                let node_id =
                    i32::try_from(node.id.get()).expect("same validated wire node identity");
                let destination = (FragmentId::from(fragment.id().get()), node_id);
                entries.insert(
                    destination,
                    Arc::new(ConnectorAttemptAccessEntry {
                        content_target,
                        #[cfg(novarocks_dev_controls)]
                        scan_table: Some(scan_table),
                        catalog_properties: catalog,
                        planning_pin: generation,
                        rewritten_target_binding: access.rewritten_target_fact().map(|_| binding),
                        access,
                    }),
                );
            }
        }
        assert!(reads.is_empty(), "same prepared read inventory");
        LogicalExecutionAccessScope { entries }
    }
}

pub fn attempt_access_for_completed_plan(
    plan: &novarocks_physical_plan::PhysicalPlan,
    mut reads: BTreeMap<novarocks_physical_plan::ConnectorReadOccurrenceId, FrozenReadCapability>,
) -> Result<ConnectorAttemptAccessPlan, String> {
    // A capability cannot be copied, so each is taken out as its scan claims
    // it. Two scans claiming one occurrence would leave the second with
    // nothing, which is what the absent entry below reports.
    let mut entries = BTreeMap::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let novarocks_physical_plan::NodeKind::Scan { occurrence, .. } = &node.kind else {
                continue;
            };
            let FrozenReadCapability {
                binding,
                access,
                generation,
                catalog,
                content_target,
                #[cfg(novarocks_dev_controls)]
                scan_table,
            } = reads.remove(occurrence).ok_or_else(|| {
                format!(
                    "completed plan scans connector read occurrence {} with no frozen read",
                    occurrence.get()
                )
            })?;
            let node_id = i32::try_from(node.id.get()).map_err(|_| {
                format!("scan node {} exceeds the wire node identity", node.id.get())
            })?;
            let fragment_id = FragmentId::from(fragment.id().get());
            if entries
                .insert(
                    (fragment_id, node_id),
                    Arc::new(ConnectorAttemptAccessEntry {
                        content_target,
                        #[cfg(novarocks_dev_controls)]
                        scan_table: Some(scan_table),
                        catalog_properties: catalog,
                        planning_pin: generation,
                        rewritten_target_binding: access.rewritten_target_fact().map(|_| binding),
                        access,
                    }),
                )
                .is_some()
            {
                return Err(format!(
                    "duplicate connector attempt access fragment_id={fragment_id} node_id={node_id}"
                ));
            }
        }
    }
    Ok(LogicalExecutionAccessScope { entries })
}

impl LogicalExecutionAccessScope {
    pub fn rewritten_target_fact(
        &self,
    ) -> Result<
        Option<
            &novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
        String,
    > {
        let mut matches = self.entries.values().filter_map(|entry| {
            entry
                .rewritten_target_binding
                .zip(entry.access.rewritten_target_fact())
        });
        let Some((binding, fact)) = matches.next() else {
            return Ok(None);
        };
        if let Some((duplicate, _)) = matches.next() {
            return Err(format!(
                "writer attempt received multiple rewritten targets: {binding:?}, {duplicate:?}",
            ));
        }
        Ok(Some(fact))
    }

    pub fn share(
        &self,
        fragment_id: FragmentId,
        node_id: i32,
    ) -> Option<Arc<ConnectorAttemptAccessEntry>> {
        self.entries.get(&(fragment_id, node_id)).cloned()
    }

    pub fn iter(&self) -> impl Iterator<Item = (FragmentId, i32, &ConnectorAttemptAccessEntry)> {
        self.entries
            .iter()
            .map(|(&(fragment_id, node_id), entry)| (fragment_id, node_id, entry.as_ref()))
    }
}

impl ConnectorAttemptAccessEntry {
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_initializer_test(
        catalog_properties: CatalogProperties,
        planning_pin: ConnectorControlPlanningPin,
        access: ConnectorReadAttemptAccess,
    ) -> Arc<Self> {
        assert_eq!(
            access.frozen().binding().catalog_handle(),
            catalog_properties.handle()
        );
        assert_eq!(
            &access.frozen().binding().catalog_binding(),
            planning_pin.binding().descriptor()
        );
        Arc::new(Self {
            content_target: false,
            #[cfg(novarocks_dev_controls)]
            scan_table: None,
            catalog_properties,
            planning_pin,
            access,
            rewritten_target_binding: None,
        })
    }

    pub const fn access(&self) -> &ConnectorReadAttemptAccess {
        &self.access
    }

    pub const fn catalog_properties(&self) -> &CatalogProperties {
        &self.catalog_properties
    }

    pub const fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        &self.planning_pin
    }
}
