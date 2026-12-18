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

//! Actual final-owner scan links through the complete read contract seal.
//! The identity private compiler is a pure contract fixture, not an installed
//! connector implementation, plan lowering or connector capability proof.

use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use novarocks_connector_api::{ConnectorReadProgramCompiler, ConnectorReadProgramRecipe};
use novarocks_connector_types::*;
use novarocks_local_program::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, NR_LOGICAL_TYPE_KEY, ValueLogicalType,
};
use novarocks_scalar_types::{CompileControlError, PureCompileControl};
use std::collections::BTreeMap;
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let index = trace.len();
        trace.push(units);
        if let Some((at, cause)) = self.stop.clone()
            && index == at
        {
            return Err(cause);
        }
        Ok(())
    }
}
struct IdentityFixture;
impl ConnectorReadProgramCompiler for IdentityFixture {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        frozen: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<Self::Error>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)
            .map_err(PureConnectorCompileError::Control)?;
        let public = frozen.public_facts();
        assert_eq!(public.source().input_version().as_bytes(), &[9]);
        assert_eq!(public.logical_types(), &[ValueLogicalType::Json]);
        assert!(
            !public
                .schema()
                .field(0)
                .metadata()
                .contains_key(NR_LOGICAL_TYPE_KEY)
        );
        work.step().map_err(PureConnectorCompileError::Control)?;
        let canonical = canonical(frozen.scan().recipe());
        work.finish().map_err(PureConnectorCompileError::Control)?;
        Ok(canonical)
    }
}
fn canonical(draft: &ConnectorReadRelationRecipeDraft) -> ConnectorReadRelationRecipeDraft {
    let payload = |source: &ConnectorEncodedPayload| {
        ConnectorEncodedPayload::new(
            source.header().clone(),
            Bytes::from_static(b"canonical-private"),
        )
    };
    ConnectorReadRelationRecipeDraft::try_new(
        draft.binding().clone(),
        ConnectorReadRelationPayload::new(
            draft.relation().kind(),
            payload(draft.relation().table()),
            payload(draft.relation().view()),
        ),
        draft.columns().iter().map(payload).collect(),
    )
    .unwrap()
}
fn draft() -> ConnectorReadRelationRecipeDraft {
    let connector = ConnectorName::parse("fixture").unwrap();
    let selected_catalog_name = CatalogName::parse("fixture").unwrap();
    let catalog = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let binding = ConnectorReadBinding::new(
        CatalogConnectorBinding {
            connector_name: connector.clone(),
            catalog_name: selected_catalog_name,
        },
        catalog.clone(),
    );
    let payload = |category| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(connector.clone(), catalog.clone(), category),
            Bytes::from_static(b"original-private"),
        )
    };
    ConnectorReadRelationRecipeDraft::try_new(
        binding,
        ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            payload(ConnectorCodecCategory::ReadTable),
            payload(ConnectorCodecCategory::ReadView),
        ),
        vec![payload(ConnectorCodecCategory::ReadColumn)],
    )
    .unwrap()
}
fn schema() -> Schema {
    Schema::new_with_metadata(
        vec![
            Field::new("json_source", DataType::LargeBinary, true).with_metadata(HashMap::from([
                ("connector.field-id".into(), "17".into()),
                ("connector.note".into(), "retained".into()),
            ])),
        ],
        HashMap::from([("connector.schema".into(), "source-generation".into())]),
    )
}
fn frozen() -> FrozenConnectorRead {
    let scan = FrozenConnectorScan::try_new(
        draft(),
        vec![StaticScanAssignment::new(
            Arc::from("json_source"),
            ConnectorValueType::NonComparable,
        )],
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        vec![],
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap();
    let public =
        ConnectorReadPublicFacts::try_new(source, None, schema(), vec![ValueLogicalType::Json])
            .unwrap();
    FrozenConnectorRead::try_new(scan, public).unwrap()
}
fn recipe() -> ConnectorReadProgramRecipe {
    ConnectorReadProgramRecipe::try_compile_with_connector(
        &frozen(),
        &IdentityFixture,
        &Control::default(),
    )
    .unwrap()
}
fn value_type(logical: ValueLogicalType, field: &Field) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        field.data_type().clone(),
        field.is_nullable(),
        logical,
    )
    .unwrap()
}
pub(super) fn checked(
    source: ProgramScanSource,
    schema: Schema,
    logical: ValueLogicalType,
) -> super::Fixture {
    checked_scans(vec![source], schema, logical)
}
/// Each local node keeps its own distinct diagnostic source; node 0 keeps the
/// sparse maximum used by the single-scan fixture.
fn source_id(index: usize) -> DiagnosticSourceNodeId {
    DiagnosticSourceNodeId::new(u32::MAX - index as u32)
}
/// One scan as the root, or several scans under one UnionAll root. Every node
/// shares the one exact public layout; no runtime split is represented.
fn checked_scans(
    sources: Vec<ProgramScanSource>,
    schema: Schema,
    logical: ValueLogicalType,
) -> super::Fixture {
    let ty = value_type(logical, schema.field(0));
    let layout = StaticLayout::try_new(Arc::new(schema), Arc::from([SlotId::new(1)])).unwrap();
    let mut nodes = Vec::new();
    let mut requirements = Vec::new();
    for (index, source) in sources.into_iter().enumerate() {
        requirements.push(BindingRequirement::Scan {
            node: ProgramNodeId::new(index),
            kind: ScanSourceKind::Connector {
                relation: source.relation_header().clone(),
            },
            layout: layout.clone(),
        });
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(index),
            vec![source_id(index)],
            ProgramNodeKind::Scan {
                source,
                runtime_filters: vec![].into(),
                residuals: Vec::new(),
                limit: None,
            },
            layout.clone(),
        ));
    }
    if nodes.len() > 1 {
        let inputs = (0..nodes.len()).map(ProgramNodeId::new).collect();
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(nodes.len()),
            vec![source_id(nodes.len())],
            ProgramNodeKind::UnionAll { inputs },
            layout.clone(),
        ));
    }
    let count = nodes.len();
    requirements.push(BindingRequirement::ResultSink {
        layout: layout.clone(),
    });
    let graph = LocalProgramGraph::try_new_with_sink(
        nodes,
        ProgramNodeId::new(count - 1),
        &[],
        CompileProfile::new(
            NonZeroUsize::new(1).unwrap(),
            None,
            layout.identity().unwrap(),
            KernelAbiVersion::CURRENT,
        ),
        BindingRequirements::try_new(requirements).unwrap(),
        Some(StaticSinkProgram::Result),
    )
    .unwrap();
    let channels = (0..count)
        .map(|index| {
            (
                ProgramChannelSite::Layout {
                    node: ProgramNodeId::new(index),
                    role: ProgramChannelLayoutRole::NodeOutput,
                    ordinal: 0,
                },
                ty.clone(),
            )
        })
        .collect();
    super::Fixture {
        graph,
        units: vec![],
        calls: vec![],
        channels,
    }
}
fn finish(
    checked: super::Fixture,
    control: &dyn PureCompileControl,
) -> Result<LocalProgram, LocalProgramCompileError> {
    finish_with(checked, scan_address(0, u32::MAX), control)
}
fn scan_address(node: usize, scan_node: u32) -> BTreeMap<ProgramNodeId, CompiledScanInput> {
    BTreeMap::from([(ProgramNodeId::new(node), CompiledScanInput { scan_node })])
}
fn finish_with(
    checked: super::Fixture,
    scan_inputs: BTreeMap<ProgramNodeId, CompiledScanInput>,
    control: &dyn PureCompileControl,
) -> Result<LocalProgram, LocalProgramCompileError> {
    let count = checked.graph.nodes().len();
    super::finish(
        checked,
        (0..count)
            .map(|index| LocalOperatorProvenance {
                id: LocalOperatorId::new(index as u32),
                lowered_nodes: Box::from([ProgramNodeId::new(index)]),
                sources: Box::from([source_id(index)]),
                origin: LocalOperatorOrigin::Direct,
                cost_owner: LocalOperatorId::new(index as u32),
                metrics: OperatorMetricAggregation {
                    cpu_time: MetricAggregation::Sum,
                    wall_time: MetricAggregation::Maximum,
                    peak_retained_bytes: MetricAggregation::Maximum,
                },
            })
            .collect(),
        &(0..count).map(source_id).collect(),
        CompiledProgramFacts {
            input_completion: novarocks_local_program::InputCompletion::MayShortCircuit,
            writes: BTreeMap::new(),
            exchange_inputs: BTreeMap::new(),
            scan_inputs,
            aggregates: BTreeMap::new(),
        },
        control,
    )
}

#[test]
fn complete_read_seal_preserves_explicit_json_without_duplicating_root_field_tag() {
    let recipe = recipe();
    let facts = recipe.frozen().public_facts().clone();
    let shared: ProgramScanSource = recipe.clone().into();
    let checked = checked(shared.clone(), schema(), ValueLogicalType::Json);
    let graph_ptr = checked.graph.nodes().as_ptr();
    let program = finish(checked, &Control::default()).unwrap();
    assert_eq!(program.graph().nodes().as_ptr(), graph_ptr);
    let ProgramNodeKind::Scan { source, .. } = program.graph().nodes()[0].kind() else {
        panic!("scan");
    };
    assert!(Arc::ptr_eq(&shared, source));
    let retained = source.as_ref();
    assert_eq!(retained, &recipe);
    assert_eq!(retained.frozen().public_facts(), &facts);
    assert_eq!(
        retained.frozen().public_facts().logical_types(),
        &[ValueLogicalType::Json]
    );
    assert!(
        !retained
            .frozen()
            .public_facts()
            .schema()
            .field(0)
            .metadata()
            .contains_key(NR_LOGICAL_TYPE_KEY)
    );
    assert_eq!(
        retained
            .frozen()
            .scan()
            .recipe()
            .relation()
            .table()
            .payload()
            .as_ref(),
        b"canonical-private"
    );
    assert_eq!(
        retained.frozen().scan().recipe().columns()[0]
            .payload()
            .as_ref(),
        b"canonical-private"
    );

    assert_eq!(
        retained.frozen().public_facts().source().selection_digest(),
        [7; 32]
    );
}

#[test]
fn final_read_links_reject_source_schema_and_same_carrier_logical_retagging() {
    let site = ProgramChannelSite::Layout {
        node: ProgramNodeId::new(0),
        role: ProgramChannelLayoutRole::NodeOutput,
        ordinal: 0,
    };
    let exact = recipe();
    assert_eq!(
        finish(
            checked(exact.clone().into(), schema(), ValueLogicalType::Physical),
            &Control::default()
        )
        .unwrap_err(),
        LocalProgramCompileError::Connector(ConnectorLinkError::TypeMismatch(site))
    );
    let mut meta = schema().metadata().clone();
    meta.insert(
        "connector.schema".to_string(),
        "foreign-generation".to_string(),
    );
    let foreign_meta = Schema::new_with_metadata(schema().fields().clone(), meta);
    assert_eq!(
        finish(
            checked(exact.clone().into(), foreign_meta, ValueLogicalType::Json),
            &Control::default()
        )
        .unwrap_err(),
        LocalProgramCompileError::Connector(ConnectorLinkError::SchemaMetadata(
            ProgramNodeId::new(0)
        ))
    );
    for field in [
        schema().field(0).clone().with_name("foreign_alias"),
        schema().field(0).clone().with_nullable(false),
        Field::new("json_source", DataType::Binary, true),
    ] {
        let changed = Schema::new_with_metadata(vec![field], schema().metadata().clone());
        let logical = if changed.field(0).data_type() == &DataType::Binary {
            ValueLogicalType::Physical
        } else {
            ValueLogicalType::Json
        };
        assert_eq!(
            finish(
                checked(exact.clone().into(), changed, logical),
                &Control::default()
            )
            .unwrap_err(),
            LocalProgramCompileError::Connector(ConnectorLinkError::FieldMismatch {
                node: ProgramNodeId::new(0),
                ordinal: 0
            })
        );
    }
}

#[test]
fn actual_final_scan_owner_refusals_keep_original_control_at_every_callback() {
    let source = checked(recipe().into(), schema(), ValueLogicalType::Json);
    let baseline = Control::default();
    finish(source.clone(), &baseline).unwrap();
    let trace = baseline.trace.into_inner().unwrap();
    assert!(trace.iter().any(|units| *units > 0));
    for at in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Mutex::default(),
                stop: Some((at, cause.clone())),
            };
            let error = finish(source.clone(), &control).unwrap_err();
            assert_eq!(error, LocalProgramCompileError::Control(cause.clone()));
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            assert_eq!(
                std::error::Error::source(&error)
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
        }
    }
}

#[test]
fn scan_input_addresses_cover_exactly_the_actual_scans() {
    let source = checked(recipe().into(), schema(), ValueLogicalType::Json);
    assert_eq!(
        finish_with(source.clone(), BTreeMap::new(), &Control::default()).unwrap_err(),
        LocalProgramCompileError::ScanInputMismatch(ProgramNodeId::new(0))
    );
    // An address for a node outside the graph is not hidden by the node walk.
    let mut outside = scan_address(0, u32::MAX);
    outside.insert(ProgramNodeId::new(9), CompiledScanInput { scan_node: 3 });
    assert_eq!(
        finish_with(source.clone(), outside, &Control::default()).unwrap_err(),
        LocalProgramCompileError::ScanInputMismatch(ProgramNodeId::new(9))
    );
    let program = finish(source, &Control::default()).unwrap();
    assert_eq!(program.scan_inputs(), &scan_address(0, u32::MAX));
    assert!(program.exchange_inputs().is_empty());
}

#[test]
fn two_scans_never_share_one_physical_scan_node_and_the_union_is_not_addressed() {
    let source = checked_scans(
        vec![recipe().into(), recipe().into()],
        schema(),
        ValueLogicalType::Json,
    );
    let mut shared = scan_address(0, 5);
    shared.insert(ProgramNodeId::new(1), CompiledScanInput { scan_node: 5 });
    assert_eq!(
        finish_with(source.clone(), shared, &Control::default()).unwrap_err(),
        LocalProgramCompileError::DuplicateScanNode(5)
    );
    let mut distinct = scan_address(0, 5);
    distinct.insert(ProgramNodeId::new(1), CompiledScanInput { scan_node: 6 });
    // The non-scan UnionAll root is never an addressed scan.
    let mut union = distinct.clone();
    union.insert(ProgramNodeId::new(2), CompiledScanInput { scan_node: 7 });
    assert_eq!(
        finish_with(source.clone(), union, &Control::default()).unwrap_err(),
        LocalProgramCompileError::ScanInputMismatch(ProgramNodeId::new(2))
    );
    let program = finish_with(source, distinct.clone(), &Control::default()).unwrap();
    assert_eq!(program.scan_inputs(), &distinct);
}
