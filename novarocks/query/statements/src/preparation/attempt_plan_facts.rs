// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The plan facts one attempt reads while it runs.

use crate::query_control::StatementDetailPlanNode;
use novarocks_coordination::manifest::FragmentId;
use novarocks_sql::compiler::{FragmentNumbers, PlanDisplayDraft};
use std::{collections::BTreeMap, sync::Arc};

use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnHandle, ConnectorReadConstraint, runtime::ConnectorReadAssignment,
};
use novarocks_connector_types::WriteTargetOrdinal;

use super::attempt_runtime_filter_facts::AttemptRuntimeFilterFacts;

/// What the statement detail reads of one plan, by original fragment.
pub struct StatementDetailNodes {
    /// Empty when the executed nodes have no wire identity.
    pub nodes: BTreeMap<FragmentId, Box<[StatementDetailPlanNode]>>,
    pub display: Option<PlanDisplayDraft>,
}

/// A client-visible name paired with the completed producer's full binding.
/// This owner remains independent of the completed plan and keeps its creation
/// lifetime when the plan representation has been released.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanOutputColumn {
    pub name: String,
    pub ty: novarocks_scalar_types::FunctionValueType,
}

#[cfg(any(test, feature = "test-support"))]
impl PlanOutputColumn {
    pub fn data_type(&self) -> &arrow::datatypes::DataType {
        self.ty.data_type()
    }

    pub fn nullable(&self) -> bool {
        self.ty.nullable()
    }

    pub fn logical_type(&self) -> novarocks_scalar_types::ValueLogicalType {
        self.ty.logical_type()
    }
}

/// Test authors declare their intended root domain explicitly. This constructor
/// never reads a Field annotation and refuses impossible carrier declarations.
#[cfg(any(test, feature = "test-support"))]
pub fn declared_test_value(
    data_type: arrow::datatypes::DataType,
    nullable: bool,
    domain: novarocks_physical_plan::ResultValueDomain,
) -> Result<novarocks_scalar_types::FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    use novarocks_physical_plan::ResultValueDomain as D;
    use novarocks_scalar_types::ValueLogicalType as L;
    novarocks_scalar_types::FunctionValueType::try_with_logical_type(
        data_type,
        nullable,
        match domain {
            D::Plain => L::Physical,
            D::HyperLogLog => L::HyperLogLog,
            D::QDigestBigint => L::QDigestBigint,
            D::QDigestReal => L::QDigestReal,
            D::QDigestDouble => L::QDigestDouble,
            D::TDigest => L::TDigest,
            D::SetDigest => L::SetDigest,
            D::Color => L::Color,
            D::Json => L::Json,
            D::Variant => L::Variant,
            D::Object => L::Object,
            D::Percentile => L::Percentile,
        },
    )
}

/// What an attempt reads about its plan after preparation has finished with
/// it.
///
/// These are values, not a borrow of the representation that produced them.
/// An attempt asks how rows move between fragments, whether any runtime
/// filter has a channel to deploy, and which write targets its root owns --
/// none of which requires knowing whether a sealed plan or a completed plan
/// built it. Projecting once, here, is what lets both answer.
/// One connector read of this plan, as the attempt that opens it reads it.
///
/// Everything here is a plan fact. The capability that performs the read is
/// not: it belongs to the attempt and is joined to these facts when the split
/// source is opened.
pub struct AttemptScanFacts {
    pub fragment_id: FragmentId,
    pub plan_node_id: i32,
    /// The connector columns this scan reads, in the order it produces them.
    pub assignments: Vec<ConnectorReadAssignment>,
    /// Which runtime filter constrains which connector column, already
    /// resolved against the assignments.
    pub dynamic_filters: Vec<(u32, ConnectorReadColumnHandle)>,
    pub constraint: ConnectorReadConstraint,
    pub split_samples: Box<[f64]>,
    /// See [`super::package_reads::FrozenReadEncoding::session`].
    pub session: novarocks_connector_api::connector::read_stack::ConnectorSession,
}

/// One exchange edge, as the pieces that place and connect tasks read it.
///
/// The placement and delivery fields are what the task graph and the runtime-filter compiler
/// actually read. The sealed plan's own edge additionally carries the
/// analyzer expressions a hash partition was derived from and the payloads
/// of the CTE and change-stream edge kinds; nothing on this path reads
/// those, and a completed plan names its partition keys by value rather than
/// by expression, so carrying them would put something in the contract that
/// only one of the two representations can fill.
#[derive(Clone, Copy, Debug)]
pub struct AttemptEdgeFacts {
    pub source_fragment_id: FragmentId,
    pub target_fragment_id: FragmentId,
    pub target_exchange_node_id: i32,
    pub partition_kind: AttemptPartitionKind,
    pub delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
}

/// The transport topology choice needed by Task placement for one edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptPartitionKind {
    Unpartitioned,
    Random,
    Hash,
}

pub struct WriteRootFacts {
    targets: Box<[WriteTargetOrdinal]>,
    summary_kinds: novarocks_result_types::PerKind<()>,
}

impl WriteRootFacts {
    /// Both facts come from the same completed publication-owning TableFinish.
    pub fn new(
        targets: Box<[WriteTargetOrdinal]>,
        summary_kinds: novarocks_result_types::PerKind<()>,
    ) -> Self {
        Self {
            targets,
            summary_kinds,
        }
    }
    pub fn targets(&self) -> &[WriteTargetOrdinal] {
        &self.targets
    }
    pub const fn summary_kinds(&self) -> &novarocks_result_types::PerKind<()> {
        &self.summary_kinds
    }
}

pub struct AttemptPlanFacts {
    scheduling: super::fragment_scheduling::FragmentSchedulingFacts,
    edges: Box<[AttemptEdgeFacts]>,
    scans: Box<[AttemptScanFacts]>,
    runtime_filters: AttemptRuntimeFilterFacts,
    submission: super::submission::SubmissionPlanFacts,
    write_root: Option<WriteRootFacts>,
    numbers: FragmentNumbers,
    detail_nodes: Option<Arc<StatementDetailNodes>>,
}

impl AttemptPlanFacts {
    /// The same facts, for a plan that was completed rather than sealed.
    pub fn from_completed(
        scheduling: super::fragment_scheduling::FragmentSchedulingFacts,
        edges: Vec<AttemptEdgeFacts>,
        scans: Vec<AttemptScanFacts>,
        submission: super::submission::SubmissionPlanFacts,
        runtime_filters: AttemptRuntimeFilterFacts,
        write_root: Option<WriteRootFacts>,
        numbers: FragmentNumbers,
    ) -> Self {
        Self {
            scheduling,
            edges: edges.into_boxed_slice(),
            scans: scans.into_boxed_slice(),
            runtime_filters,
            submission,
            write_root,
            numbers,
            detail_nodes: None,
        }
    }

    pub fn with_detail_nodes(mut self, nodes: Option<StatementDetailNodes>) -> Self {
        self.detail_nodes = nodes.map(Arc::new);
        self
    }

    pub fn detail_nodes(&self) -> Option<Arc<StatementDetailNodes>> {
        self.detail_nodes.clone()
    }

    /// The public stage number of each fragment.
    pub const fn numbers(&self) -> &FragmentNumbers {
        &self.numbers
    }

    pub fn plan_display(&self) -> Option<&PlanDisplayDraft> {
        self.detail_nodes.as_ref()?.display.as_ref()
    }

    /// The facts scheduling reads, projected once from whichever
    /// representation built this execution.
    pub const fn scheduling(&self) -> &super::fragment_scheduling::FragmentSchedulingFacts {
        &self.scheduling
    }

    /// Every connector read this plan performs, in plan order.
    pub const fn scans(&self) -> &[AttemptScanFacts] {
        &self.scans
    }

    pub fn scan(&self, fragment_id: FragmentId, plan_node_id: i32) -> Option<&AttemptScanFacts> {
        self.scans
            .iter()
            .find(|scan| scan.fragment_id == fragment_id && scan.plan_node_id == plan_node_id)
    }

    /// The exchange edges of this plan, in the planner's own order.
    pub const fn edges(&self) -> &[AttemptEdgeFacts] {
        &self.edges
    }

    pub const fn runtime_filters(&self) -> &AttemptRuntimeFilterFacts {
        &self.runtime_filters
    }

    /// What putting this plan's fragments on the wire reads about it.
    pub const fn submission(&self) -> &super::submission::SubmissionPlanFacts {
        &self.submission
    }

    pub fn write_root_targets(&self) -> Option<&[WriteTargetOrdinal]> {
        self.write_root.as_ref().map(WriteRootFacts::targets)
    }

    /// Declared kinds from the same original TableFinish as its target set.
    /// No observed record, task status or receive order can mint this fact.
    pub fn write_root_summary_kinds(&self) -> Option<&novarocks_result_types::PerKind<()>> {
        self.write_root.as_ref().map(WriteRootFacts::summary_kinds)
    }
}
