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

//! Plan facts the host needs to deploy filters on the selected workers.
use novarocks_physical_plan::wait_graph::CycleWitness;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum RuntimeFilterLogicalDomainFacts {
    Membership {
        value_type: novarocks_physical_plan::ValueType,
        null_semantics: RuntimeFilterNullSemantics,
    },
    Ordered {
        keys: Vec<RuntimeFilterOrderKeyFacts>,
        inclusive: bool,
        comparator_digest: [u8; 32],
    },
}
#[derive(Clone, Debug)]
pub struct RuntimeFilterOrderKeyFacts {
    pub value_type: novarocks_physical_plan::ValueType,
    pub direction: RuntimeFilterSortDirection,
    pub null_order: RuntimeFilterNullOrder,
}
#[derive(Clone, Copy, Debug)]
pub enum RuntimeFilterNullSemantics {
    NeverMatches,
    NullSafeEqual,
}
#[derive(Clone, Copy, Debug)]
pub enum RuntimeFilterSortDirection {
    Ascending,
    Descending,
}
#[derive(Clone, Copy, Debug)]
pub enum RuntimeFilterNullOrder {
    First,
    Last,
}
#[derive(Clone, Debug)]
pub enum RuntimeFilterBindingRoleFacts {
    Producer,
    Consumer {
        capabilities: Vec<RuntimeFilterArtifactCapability>,
        activation: RuntimeFilterConsumerActivation,
        feedback_scan_type: Option<novarocks_physical_plan::ValueType>,
    },
}
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum RuntimeFilterArtifactCapability {
    Membership,
    OrderedRange,
    EmptyDomain,
}
#[derive(Clone, Copy, Debug)]
pub enum RuntimeFilterConsumerActivation {
    BlockingSnapshot,
    NonBlockingLive(RuntimeFilterLateApplyGranularity),
}
#[derive(Clone, Copy, Debug)]
pub enum RuntimeFilterLateApplyGranularity {
    Row,
    Batch,
    RowGroup,
    Split,
    File,
}

#[derive(Clone, Debug)]
pub struct RuntimeFilterChannelFacts {
    pub channel_id: u32,
    pub logical_domain: RuntimeFilterLogicalDomainFacts,
    pub join_membership: bool,
    pub producer_wait: RuntimeFilterProducerWait,
    pub required_consumer_capabilities: Vec<RuntimeFilterArtifactCapability>,
    pub policy: RuntimeFilterPolicyFacts,
}
/// How many of the filter's producer tasks one complete result needs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterProducerWait {
    /// Every participant that hosts a producer task sees the whole build, so
    /// each one completes the filter on its own.
    AnyReplica,
    /// Each producer task sees its own part, so all of them must finish.
    AllTasks,
}
#[derive(Clone, Copy, Debug)]
pub struct RuntimeFilterPolicyFacts {
    pub max_contribution_bytes: u64,
    pub max_artifact_bytes: u64,
}
#[derive(Clone, Debug)]
pub struct RuntimeFilterDeploymentBindingFacts {
    pub binding_id: u32,
    pub channel_id: u32,
    pub fragment_id: u32,
    pub node_id: i32,
    pub role: RuntimeFilterBindingRoleFacts,
    pub feedback_wait: Option<CoordinatorRuntimeFilterFeedbackWaitEligibility>,
    pub content_demand: bool,
    pub required_scope: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoordinatorRuntimeFilterFeedbackWaitEligibility {
    Eligible,
    IneligibleCycle { witness: Arc<CycleWitness> },
}
/// Use the scan's authored type for empty as well as nonempty domains.
/// Only include identities the feedback value conversion can preserve.
pub fn feedback_connector_type(
    ty: &novarocks_physical_plan::ValueType,
) -> Option<novarocks_connector_types::ConnectorValueType> {
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::{LARGEINT_BYTE_WIDTH, ValueLogicalType};

    if !matches!(
        ty.logical_type(),
        ValueLogicalType::Physical | ValueLogicalType::LargeInt
    ) || ty.value_type().temporal().is_some()
    {
        return None;
    }
    match ty.data_type() {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::Date32
        | DataType::Decimal128(_, _)
        | DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH)
        | DataType::Timestamp(_, None) => {}
        DataType::Timestamp(_, Some(zone)) if zone.eq_ignore_ascii_case("UTC") => {}
        _ => return None,
    }
    novarocks_connector_types::connector_type_for_value_type(ty)
}

/// A signed largeint key preserves equality through its big-endian bytes,
/// but the connector orders Fixed lexicographically. Floats have no RF bounds.
pub fn feedback_supports_bounds(ty: novarocks_connector_types::ConnectorValueType) -> bool {
    use novarocks_connector_types::ConnectorValueType::{Double, Fixed, Real};
    ty.is_orderable() && !matches!(ty, Real | Double | Fixed { .. })
}
