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

//! Physical plans for testing sealed preparation without a statement runtime.
use crate::{PlanScanIdentity, PlanSeal, execution_plan::ExecutionPlanFacts};
use arrow::datatypes::DataType;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding, ConnectorReadRelationKind,
    ConnectorReadRelationPayload,
};
use novarocks_physical_plan::PhysicalPlan;
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadOccurrenceId, ConnectorReadReference, Distribution,
    ExactInputVersion, FragmentBuilder, FragmentId, FragmentSink, MetadataRelation,
    MetadataRelationKind, NodeKind, PhysicalProperties, PipelineDopDomain, PlanBuilder,
    PlanVersionId, Relation, RelationField, RowMultiplicity, ValueOrigin, ValueType,
};
use std::sync::Arc;

pub fn noop(version: [u8; 16]) -> PhysicalPlan {
    let mut fragment = FragmentBuilder::new(FragmentId::new(0));
    let root = fragment.reserve_node_id().expect("node id");
    fragment
        .add_values(root, Box::default(), Box::default())
        .expect("empty values");
    let fragment = fragment
        .finish_definition(
            root,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: true,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("no-op fragment");
    let mut builder = PlanBuilder::new(PlanVersionId::try_new(version).expect("plan version"));
    builder.add_fragment(fragment).expect("one fragment");
    builder.finish().expect("plan")
}
pub fn scan(version: [u8; 16]) -> PhysicalPlan {
    let connector_name = ConnectorName::parse("iceberg").expect("connector name");
    let catalog_name = CatalogName::parse("fixture").expect("catalog name");
    let catalog = CatalogHandle::new(catalog_name.clone(), CatalogVersion::from_bytes([3; 32]));
    let binding = ConnectorReadBinding::new(catalog.clone(), connector_name.clone());
    let encoded = |category, byte| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(connector_name.clone(), catalog.clone(), category),
            vec![byte].into(),
        )
    };
    let field = ConnectorColumnReference {
        column_payload: encoded(ConnectorCodecCategory::ReadColumn, 33),
    };
    let properties = PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: Distribution::Unconstrained,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let relation = Relation::Metadata(MetadataRelation {
        kind: MetadataRelationKind::try_new("iceberg.manifest.entries").expect("relation kind"),
        read: ConnectorReadReference {
            binding,
            input_version: ExactInputVersion::try_new(vec![9]).expect("input version"),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::SystemTable,
                encoded(ConnectorCodecCategory::ReadTable, 1),
                encoded(ConnectorCodecCategory::ReadView, 2),
            ),
        },
        selection_digest: [8; 32],
        schema: Box::from([RelationField {
            column: field.clone(),
            ty: ValueType::new(DataType::Int64, false),
        }]),
        provided_properties: properties,
        coverage_evidence: Box::from([4]),
    });
    let mut fragment = FragmentBuilder::new(FragmentId::new(1));
    let root = fragment.reserve_node_id().expect("scan node id");
    let value = fragment
        .add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::ConnectorField {
                scan_node: root,
                field: field.clone(),
            },
        )
        .expect("scan output");
    fragment
        .add_scan(
            root,
            NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(relation),
                connector_outputs: Box::from([(field, value)]),
                residuals: Box::default(),
            },
            Box::from([value]),
        )
        .expect("scan node");
    let fragment = fragment
        .finish_definition(
            root,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("scan fragment");
    let mut builder = PlanBuilder::new(PlanVersionId::try_new(version).expect("plan version"));
    builder.add_fragment(fragment).expect("one fragment");
    builder.finish().expect("scan plan")
}
#[derive(Clone, Debug)]
pub struct Plan {
    pub plan: Arc<PhysicalPlan>,
    scans: Vec<PlanScanIdentity>,
}
impl Plan {
    pub fn completion(version: [u8; 16]) -> Arc<Self> {
        Arc::new(Self {
            plan: Arc::new(noop(version)),
            scans: vec![],
        })
    }
    pub fn one_scan(version: [u8; 16]) -> Arc<Self> {
        let plan = Arc::new(scan(version));
        let key = PlanScanIdentity::new(PlanSeal::Version(plan.version()), 1, 0);
        Arc::new(Self {
            plan,
            scans: vec![key],
        })
    }
}
impl ExecutionPlanFacts for Plan {
    fn plan_identity(&self) -> PlanSeal {
        PlanSeal::Version(self.plan.version())
    }
    fn scan_identities(&self) -> &[PlanScanIdentity] {
        &self.scans
    }
    fn row_carrier(&self) -> Result<crate::delivery::ResultRowCarrier, String> {
        Err("no root row carrier".into())
    }
    fn result_schema(&self) -> Option<crate::delivery::ResultSchema> {
        None
    }
    fn effect(&self) -> novarocks_coordination_types::ExecutionEffect {
        novarocks_coordination_types::ExecutionEffect::None
    }
    fn finish_boundary(&self) -> novarocks_logical_execution::start::LogicalFinishBoundary {
        novarocks_logical_execution::start::LogicalFinishBoundary::TaskCompletion
    }
}
