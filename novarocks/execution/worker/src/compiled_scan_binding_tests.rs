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

//! The compiled scan binder against the installed fixture read execution,
//! and a compiled scan package for host-level tests.
//!
//! The fixture read execution belongs to connector `fixture` over catalog
//! `test.typed` at generation `[1; 32]`; its codec decodes every column
//! payload as one connector column. Its pure program compiler keeps the
//! frozen private bytes, because the fixture connector has none.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use novarocks_connector_api::{
    ConnectorReadProgramCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorError, ConnectorName, ConnectorReadArtifactCoverage,
    ConnectorReadBinding, ConnectorReadInputVersion, ConnectorReadProperties,
    ConnectorReadPublicFacts, ConnectorReadRelationPayload, ConnectorReadRelationRecipeDraft,
    ConnectorReadStaticFacts, ConnectorValueType, Domain, PureConnectorCompileError,
    StaticScanAssignment, StaticScanDynamicFilter, TupleDomain,
};
use novarocks_resource_api::stop::StopSource;

use novarocks_local_program::SlotId;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};

use super::*;
use crate::connector_scan_test_support::test_support;

/// The physical scan node every fixture scan is addressed by.
pub(crate) const SCAN_NODE: i32 = 10;

// The fixture connector owns one complete metadata generation. This exact
// opaque coverage statement belongs to that fixture, not a product connector.
const FIXTURE_METADATA_COVERAGE: &[u8] = b"fixture.metadata/complete-generation-1";

struct Unbounded;
impl PureCompileControl for Unbounded {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

/// The fixture connector's pure read compiler: it validates nothing private
/// and keeps the frozen bytes, so the public facts pass unchanged.
struct FixturePort;
impl ConnectorReadProgramCompiler for FixturePort {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        input: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<ConnectorError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        work.step()?;
        work.finish()?;
        Ok(input.scan().recipe().clone())
    }
}

/// The pure connector catalog that seals fixture reads.
pub(crate) fn fixture_connectors() -> PureConnectorProgramCatalog<ConnectorError> {
    let connector = ConnectorName::parse("fixture").unwrap();
    PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            true,
            false,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            Some(Arc::new(FixturePort)
                as Arc<
                    dyn ConnectorReadProgramCompiler<Error = ConnectorError>,
                >),
            None,
        )],
        &Unbounded,
    )
    .unwrap()
}

/// A read binding over the fixture catalog generation, owned by `connector`.
fn binding(connector: &str) -> ConnectorReadBinding {
    let selected_catalog_name = CatalogName::try_from_canonical("test.typed").unwrap();
    ConnectorReadBinding::new(
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([1; 32])),
        ConnectorName::parse(connector).unwrap(),
    )
}

fn payload(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    value: &'static [u8],
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        Bytes::from_static(value),
    )
}

fn column_payloads(binding: &ConnectorReadBinding) -> Vec<ConnectorEncodedPayload> {
    [b"column-1" as &'static [u8], b"column-2"]
        .into_iter()
        .map(|bytes| payload(binding, ConnectorCodecCategory::ReadColumn, bytes))
        .collect()
}

/// The connector's projected fields, which a compiled scan layout keeps.
fn public_schema() -> Schema {
    Schema::new_with_metadata(
        ["v0", "v1"]
            .into_iter()
            .enumerate()
            .map(|(id, name)| {
                Field::new(name, DataType::Int64, false).with_metadata(HashMap::from([(
                    "provider.field-id".into(),
                    (id + 1).to_string(),
                )]))
            })
            .collect::<Vec<_>>(),
        HashMap::from([("provider.schema".into(), "generation-1".into())]),
    )
}

// This fixture owns a fresh, single-reserve map. Its original backing
// invoice bounds source inspection; it never grants construction capacity.
fn bounded_source_attributes(entries: Vec<(String, String)>) -> (HashMap<String, String>, usize) {
    let facts = novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout::<
        String,
        String,
    >(entries.len())
    .expect("the locked fresh source map model");
    let mut source_bytes = std::mem::size_of::<HashMap<String, String>>()
        .checked_add(facts.request_bytes_upper_bound)
        .expect("source map extent");
    let mut attributes = HashMap::with_capacity(entries.len());
    for (key, value) in entries {
        source_bytes = source_bytes
            .checked_add(key.capacity())
            .unwrap()
            .checked_add(value.capacity())
            .unwrap();
        assert!(attributes.insert(key, value).is_none());
    }
    (attributes, source_bytes)
}

fn source_fixture_work(
    work: &mut CompileCheckpoints<'_>,
    units: usize,
) -> Result<(), PureConnectorCompileError<ConnectorError>> {
    for _ in 0..units {
        work.step()?;
    }
    Ok(())
}

/// One complete frozen read of `v0, v1` owned by `connector`.
fn frozen_read(
    connector: &str,
    unenforced: impl Into<novarocks_connector_types::ScanPredicate>,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    frozen_read_kind(
        connector,
        unenforced,
        dynamic_filters,
        ConnectorReadRelationKind::Table,
    )
}

fn frozen_read_kind(
    connector: &str,
    unenforced: impl Into<novarocks_connector_types::ScanPredicate>,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
    kind: ConnectorReadRelationKind,
) -> FrozenConnectorRead {
    let binding = binding(connector);
    let draft = ConnectorReadRelationRecipeDraft::try_new(
        binding.clone(),
        ConnectorReadRelationPayload::new(
            kind,
            payload(&binding, ConnectorCodecCategory::ReadTable, b"table"),
            payload(&binding, ConnectorCodecCategory::ReadView, b"transaction"),
        ),
        column_payloads(&binding),
    )
    .unwrap();
    let scan = FrozenConnectorScan::try_new(
        draft,
        ["v0", "v1"]
            .into_iter()
            .map(|name| StaticScanAssignment::new(Arc::from(name), ConnectorValueType::BigInt))
            .collect(),
        TupleDomain::all(),
        unenforced,
        None,
        dynamic_filters,
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        if kind == ConnectorReadRelationKind::SystemTable {
            FIXTURE_METADATA_COVERAGE.to_vec()
        } else {
            vec![]
        },
    )
    .unwrap();
    freeze_scan_fields(scan, source, None)
}

/// Author the two required BIGINT output ports, keeping private IDs separate
/// from arbitrary source metadata.
pub(crate) fn freeze_scan_fields(
    scan: FrozenConnectorScan,
    source: ConnectorReadStaticFacts<ScanColumnId>,
    ids: Option<[i32; 2]>,
) -> FrozenConnectorRead {
    let kind = scan.recipe().relation().kind();
    // Complete execution semantics and original connector attributes have
    // independent authors, even where their physical shapes agree.
    let original = public_schema();
    let shape_schema = Arc::new(Schema::new(
        ["v0", "v1"]
            .into_iter()
            .map(|name| Field::new(name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let execution = novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
        shape_schema.clone(),
        ["v0", "v1"]
            .into_iter()
            .map(|_| novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false))
            .collect::<Box<[_]>>(),
        storage.clone(),
    )
    .unwrap();
    let shape = novarocks_connector_types::ConnectorSourceSchemaShape::try_new(
        shape_schema,
        storage.clone(),
    )
    .unwrap();
    let fields = original
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let (attributes, source_bytes) = bounded_source_attributes(vec![(
                "provider.field-id".into(),
                (ordinal + 1).to_string(),
            )]);
            assert_eq!(
                &attributes,
                &std::collections::HashMap::<String, String>::from(field.metadata())
            );
            let mut work =
                CompileCheckpoints::try_new(&Unbounded, CompilePhase::ConnectorValidation).unwrap();
            let facts = novarocks_connector_types::ConnectorSourceFieldFacts::try_new_observed(
                Box::from([ordinal as u32]),
                ids.map(|values| values[ordinal]),
                None,
                attributes,
                &[],
                storage.clone(),
                source_bytes,
                |_| {
                    Unbounded
                        .checkpoint(CompilePhase::ConnectorValidation, 0)
                        .map_err(PureConnectorCompileError::<ConnectorError>::Control)
                },
                |units| source_fixture_work(&mut work, units),
            )
            .unwrap();
            work.finish().unwrap();
            facts
        })
        .collect::<Box<[_]>>();
    let (schema_attributes, schema_source_bytes) =
        bounded_source_attributes(vec![("provider.schema".into(), "generation-1".into())]);
    assert_eq!(
        &schema_attributes,
        &std::collections::HashMap::<String, String>::from(original.metadata())
    );
    let mut work =
        CompileCheckpoints::try_new(&Unbounded, CompilePhase::ConnectorValidation).unwrap();
    let source_facts = novarocks_connector_types::ConnectorSourceSchemaFacts::try_new_observed_with_source_invoice(
        shape,
        schema_attributes,
        fields,
        storage,
        schema_source_bytes,
        |_| Unbounded.checkpoint(CompilePhase::ConnectorValidation, 0)
            .map_err(PureConnectorCompileError::<ConnectorError>::Control),
        |units| source_fixture_work(&mut work, units),
    ).unwrap();
    work.finish().unwrap();
    let public = ConnectorReadPublicFacts::try_new_typed_with_control(
        source,
        (kind == ConnectorReadRelationKind::SystemTable).then(|| {
            novarocks_connector_types::ConnectorReadMetadataKind::try_new("fixture.metadata")
                .unwrap()
        }),
        &execution,
        &source_facts,
        &Unbounded,
    )
    .unwrap();
    assert!(
        public
            .execution_schema()
            .unwrap()
            .schema()
            .metadata()
            .is_empty()
    );
    assert_eq!(
        public.source_schema_facts().unwrap().schema_attributes(),
        &std::collections::HashMap::<String, String>::from(original.metadata())
    );
    FrozenConnectorRead::try_new(scan, public).unwrap()
}

fn recipe(read: &FrozenConnectorRead) -> ConnectorReadProgramRecipe {
    ConnectorReadProgramRecipe::try_compile_with_connector(read, &FixturePort, &Unbounded)
        .expect("the fixture connector seals its read")
}

pub(crate) fn layout() -> StaticLayout {
    let value = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("v0", DataType::Int64, false),
        Field::new("v1", DataType::Int64, false),
    ]));

    StaticLayout::try_new_typed_for_compile(
        schema,
        Arc::from([SlotId::new(1), SlotId::new(2)]),
        vec![
            (value.typed_binding().clone(), None),
            (value.typed_binding().clone(), None),
        ],
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut |_| {
            Unbounded
                .checkpoint(CompilePhase::LowerProgram, 0)
                .map_err(novarocks_local_program::LayoutCompileError::Control)
        },
        &Unbounded,
    )
    .unwrap()
}

fn bind(
    runtime: &ConnectorScanRuntime,
    recipe: &ConnectorReadProgramRecipe,
    layout: &StaticLayout,
) -> Result<Arc<dyn ScanSource>, CompiledScanBindingError> {
    bind_filtered(runtime, recipe, &[], layout)
}

fn bind_filtered(
    runtime: &ConnectorScanRuntime,
    recipe: &ConnectorReadProgramRecipe,
    consumers: &[FilterConsumerAtExpr],
    layout: &StaticLayout,
) -> Result<Arc<dyn ScanSource>, CompiledScanBindingError> {
    let scan_sources = novarocks_worker::TaskScanSourceIssuer::for_test(
        runtime.execution_id(),
        runtime.queues().key().task_key(),
    );
    bind_with_issuer(runtime, recipe, consumers, layout, scan_sources)
}

fn bind_with_issuer(
    runtime: &ConnectorScanRuntime,
    recipe: &ConnectorReadProgramRecipe,
    consumers: &[FilterConsumerAtExpr],
    layout: &StaticLayout,
    scan_sources: novarocks_worker::TaskScanSourceIssuer,
) -> Result<Arc<dyn ScanSource>, CompiledScanBindingError> {
    let options = QueryOptions::default();
    bind_compiled_scan(
        SCAN_NODE,
        recipe,
        consumers,
        layout,
        &CompiledScanTaskFacts {
            capacity: crate::connector_scan_source::TaskScanCapacity::new(1),
            control: &Unbounded,
            identity: &crate::connector_scan_test_support::test_support::operation_identity(),
            measurements: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
            #[cfg(novarocks_dev_controls)]
            reader_close_hold: None,
            runtime,
            scan_sources: crate::scan_sources::ScanSources::new(scan_sources),
            query_options: &options,
            stop: StopSource::new().view(),
            physical_input_bytes: Default::default(),
        },
    )
}

/// The component binder consumes binding metadata. Keep its input root with
/// the actual compiled unit from the same two-column test layout.
pub(crate) struct ScanMembershipKey {
    unit: Arc<novarocks_expression::CompiledExprSet>,
    root: novarocks_local_program::ProgramRootRef,
}

impl ScanMembershipKey {
    pub(crate) fn new(layout: &StaticLayout) -> Self {
        use crate::worker_task_execution::execution_host::tests::compiled_package_host::{
            constants, sealed_rand_subset,
        };
        use novarocks_expression::{
            EvaluationEnvironment, ScopeColumn, ScopeLayout, ScopeLayouts, compile_expr_set_pure,
        };
        use novarocks_expression_types::{
            BoundExprSetBuilder, ExprKind, ExprPort, RootScope, ValueId,
        };
        use novarocks_physical_plan::ConstantPools;
        use novarocks_scalar_types::{
            EvaluationDemand, FunctionValueType, SemanticParameters, ValueTypeStorageLifetime,
        };
        let mut work = CompileCheckpoints::try_new(&Unbounded, CompilePhase::LowerProgram).unwrap();
        let columns = layout
            .slots()
            .iter()
            .enumerate()
            .map(|(index, _)| ScopeColumn {
                value: ValueId::new(u32::try_from(index).unwrap()),
                ordinal: u32::try_from(index).unwrap(),
                ty: FunctionValueType::try_from_typed_binding(
                    layout.value_binding_at(index).unwrap().clone(),
                )
                .unwrap(),
            })
            .collect::<Vec<_>>();
        let key = &columns[0];
        let mut draft = BoundExprSetBuilder::new();
        let definition = draft
            .add(None, key.ty.clone(), ExprKind::input(key.value))
            .unwrap();
        let root = draft
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let port = ExprPort {
            values: columns
                .iter()
                .map(|column| (column.value, column.ty.clone()))
                .collect(),
        };
        let source = draft
            .seal(vec![port], &mut work)
            .unwrap()
            .finish(BTreeMap::new(), &mut work)
            .unwrap();
        let scope = ScopeLayout::try_new(
            Arc::clone(layout.schema()),
            columns.iter().map(|column| column.ty.clone()).collect(),
            Arc::from(columns),
            ValueTypeStorageLifetime::pure(),
            &mut work,
        )
        .unwrap();
        let unit = compile_expr_set_pure(
            &source,
            EvaluationEnvironment {
                constants: &ConstantPools::empty(),
                parameters: &SemanticParameters::try_new([]).unwrap(),
            },
            ScopeLayouts {
                ports: &[scope],
                all_ports: None,
            },
            constants(),
            &sealed_rand_subset(),
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        let binding = unit.input(unit.root(root).unwrap().use_id).unwrap();
        assert_eq!(binding.scope, RootScope::Port(0));
        assert_eq!(binding.ordinal, 0);
        let root = novarocks_local_program::ProgramRootRef::new(
            novarocks_local_program::ProgramUnitId::new(0),
            root,
        );
        Self { unit, root }
    }

    pub(crate) fn consumer(&self, binding_id: u32) -> FilterConsumerAtExpr {
        use novarocks_local_program::{
            FilterNullSemantics, StaticFilterConsumer, StaticFilterContract,
        };
        let compiled = self.unit.root(self.root.root).unwrap();
        let novarocks_scalar_types::FunctionArgumentType::Value(ty) =
            self.unit.types().get(compiled.definition.index()).unwrap()
        else {
            panic!("scan membership key has its complete value type");
        };
        FilterConsumerAtExpr {
            expr_id: self.root,
            consumer: StaticFilterConsumer::try_new(
                binding_id,
                7,
                StaticFilterContract::membership(ty, FilterNullSemantics::NeverMatches)
                    .expect("membership contract"),
            )
            .expect("membership consumer"),
        }
    }
}

fn refusal(
    runtime: &ConnectorScanRuntime,
    recipe: &ConnectorReadProgramRecipe,
    layout: &StaticLayout,
) -> CompiledScanBindingError {
    match bind(runtime, recipe, layout) {
        Ok(_) => panic!("the compiled read must be refused"),
        Err(error) => error,
    }
}

/// Nothing was registered for the scan node when this registration wins.
fn assert_unregistered(runtime: &ConnectorScanRuntime) {
    runtime
        .register_read_execution(SCAN_NODE, test_support::installed_read_execution())
        .expect("a refused bind registers no read execution");
}

#[test]
fn a_compiled_read_binds_the_installed_execution_of_its_binding() {
    let runtime = test_support::connector_scan_runtime();
    let source = bind(
        &runtime,
        &recipe(&frozen_read("fixture", TupleDomain::all(), vec![])),
        &layout(),
    )
    .expect("the fixture read binds");
    assert_eq!(source.profile_name().as_deref(), Some("ConnectorScan"));
    // Split delivery decodes against the execution this scan node registered.
    let duplicate = runtime
        .register_read_execution(SCAN_NODE, test_support::installed_read_execution())
        .expect_err("the scan node is registered once");
    assert_eq!(
        duplicate,
        crate::read_attempt::ReadExecutionRegistrationError::Duplicate {
            plan_node_id: SCAN_NODE
        }
    );
    // The connector opens only once admission installed the Task memory context.
    let early = source.bind().err().expect("no connector before admission");
    assert_eq!(
        novarocks_execution_types::failure::FailureProjection::failure_fact(&early),
        novarocks_execution_types::failure::FailureProjection::failure_fact(
            &crate::ConnectorResourceBindingError::BeforeAdmission
        )
    );
    install_task_memory(&runtime);
    source
        .bind()
        .expect("a split-driven scan binds to its installed input");
}

fn install_task_memory(runtime: &ConnectorScanRuntime) {
    let manager = novarocks_memory::LocalMemoryManager::for_worker(8192, 0, 4096).unwrap();
    let execution = runtime.execution_id();
    let id = execution.query_id();
    let query = manager
        .open_query(
            novarocks_memory::ExternalRef::new(id.high() as u64, id.low() as u64),
            None,
        )
        .unwrap();
    let scope = query
        .open_memory_context(
            &std::sync::Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding =
        novarocks_execution::runtime::query_memory::QueryMemoryBinding::for_worker_context(
            execution, &manager, scope,
        )
        .unwrap();
    runtime
        .install_connector_resource_binding(&binding)
        .expect("admission installs the Task memory scope");
}

#[test]
fn a_scan_issuer_from_another_task_cannot_register_a_read_or_open_its_provider() {
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::failure::FailureProjection;
    use std::sync::atomic::Ordering;

    let fixture = test_support::connector_scan_runtime();
    let probe = Arc::new(test_support::PendingReadProbe::default());
    let read = test_support::installed_pending_read_execution(Arc::clone(&probe));
    let runtime = ConnectorScanRuntime::new(
        fixture.execution_id(),
        Arc::new(move |catalog| {
            assert_eq!(catalog, read.binding().catalog_handle());
            Ok(read.clone())
        }),
        Arc::new(|_| panic!("a scan must not resolve a writer")),
        fixture.queues(),
        fixture.session(),
        Arc::default(),
        fixture.storage_resolver(),
        fixture.stream_host().clone(),
    );
    install_task_memory(&runtime);
    let recipe = recipe(&frozen_read("fixture", TupleDomain::all(), vec![]));
    let layout = layout();
    let task = runtime.queues().key().task_key();
    let other = novarocks_worker::TaskScanSourceIssuer::for_test(
        runtime.execution_id(),
        UniqueId::new(task.high(), task.low() ^ 1),
    );
    let error = bind_with_issuer(&runtime, &recipe, &[], &layout, other)
        .err()
        .expect("the issuer belongs to another Task on the same attempt");
    assert_eq!(error.scan_node(), Some(SCAN_NODE));
    assert_eq!(
        error.failure_fact(),
        ScanBindingContractFailure::WrongTask.failure_fact()
    );
    assert!(probe.identity.lock().unwrap().is_none());
    assert_eq!(probe.opens.load(Ordering::Acquire), 0);

    // Registration is exclusive. Only the issuer changes on this second bind.
    let source = bind(&runtime, &recipe, &layout)
        .expect("the rejected Task left the scan node unregistered");
    source.bind().expect("the owning Task opens its provider");
    assert!(probe.identity.lock().unwrap().is_some());
}

#[test]
fn system_table_read_registers_the_split_execution() {
    let runtime = test_support::connector_scan_runtime();
    let read = frozen_read_kind(
        "fixture",
        TupleDomain::all(),
        vec![],
        ConnectorReadRelationKind::SystemTable,
    );
    let source = bind(&runtime, &recipe(&read), &layout()).expect("system table binds");
    assert_eq!(source.profile_name().as_deref(), Some("ConnectorScan"));
    assert!(
        runtime
            .register_read_execution(SCAN_NODE, test_support::installed_read_execution())
            .is_err()
    );
}

#[test]
fn unsupported_relation_kinds_keep_their_binding_refusal() {
    use novarocks_execution_types::failure::FailureProjection;
    let kind = ConnectorReadRelationKind::MergeTable;
    let runtime = test_support::connector_scan_runtime();
    let read = frozen_read_kind("fixture", TupleDomain::all(), vec![], kind);
    let error = refusal(&runtime, &recipe(&read), &layout());
    assert_eq!(
        error.failure_fact(),
        ScanBindingContractFailure::UnsupportedRelation(kind).failure_fact()
    );
    assert_unregistered(&runtime);
}

#[test]
fn a_table_function_relation_binds_the_installed_execution() {
    let runtime = test_support::connector_scan_runtime();
    let read = frozen_read_kind(
        "fixture",
        TupleDomain::all(),
        vec![],
        ConnectorReadRelationKind::TableFunction,
    );
    let source = bind(&runtime, &recipe(&read), &layout()).expect("table function binds");
    assert_eq!(source.profile_name().as_deref(), Some("ConnectorScan"));
}

#[test]
fn a_compiled_read_of_another_binding_is_refused_before_registration() {
    // Same catalog generation, another connector: the installed execution of
    // that catalog is not the one this read was frozen and sealed for.
    let runtime = test_support::connector_scan_runtime();
    let error = refusal(
        &runtime,
        &recipe(&frozen_read("other", TupleDomain::all(), vec![])),
        &layout(),
    );
    assert_eq!(error.scan_node(), Some(SCAN_NODE));
    assert!(
        error
            .detail()
            .contains("does not match the installed read execution"),
        "{error}"
    );
    assert_unregistered(&runtime);
}

// The fixture codec decodes both column payloads as one connector column, so
// ordinals 0 and 1 assign the same column. Its predicate is stated once, at
// ordinal 0; a later ordinal is not that statement and is never merged.
#[test]
fn facts_about_a_column_assigned_twice_are_bound_at_its_first_ordinal() {
    let at = |ordinal| {
        TupleDomain::with_column_domains(BTreeMap::from([(
            ScanColumnId::new(ordinal),
            Domain::not_null(ConnectorValueType::BigInt),
        )]))
        .unwrap()
    };
    for compact in [false, true] {
        let predicate = |ordinal| {
            let domain = at(ordinal);
            if compact {
                novarocks_connector_types::ScanPredicate::bindings(&domain)
            } else {
                domain.into()
            }
        };
        let runtime = test_support::connector_scan_runtime();
        bind(
            &runtime,
            &recipe(&frozen_read("fixture", predicate(0), vec![])),
            &layout(),
        )
        .expect("the first ordinal states the column's predicate");

        let runtime = test_support::connector_scan_runtime();
        let error = refusal(
            &runtime,
            &recipe(&frozen_read("fixture", predicate(1), vec![])),
            &layout(),
        );
        assert!(
            error
                .detail()
                .contains("stated at ordinal 1 of a connector column first assigned at ordinal 0"),
            "{error}"
        );
        assert_unregistered(&runtime);
    }
}

// The connector prunes nothing in this milestone, so a filtered read binds
// the same connector source as an unfiltered one once its frozen dynamic filter
// names exactly the scan's consumer binding of that filter.
#[test]
fn a_compiled_read_binds_dynamic_filters_that_match_its_consumer_bindings() {
    let layout = layout();
    let key = ScanMembershipKey::new(&layout);
    let runtime = test_support::connector_scan_runtime();
    let source = bind_filtered(
        &runtime,
        &recipe(&frozen_read(
            "fixture",
            TupleDomain::all(),
            vec![StaticScanDynamicFilter::new(7, Arc::from("v0"))],
        )),
        &[key.consumer(3)],
        &layout,
    )
    .expect("dynamic filter 7 is binding 3's");
    assert_eq!(source.profile_name().as_deref(), Some("ConnectorScan"));
    runtime
        .register_read_execution(SCAN_NODE, test_support::installed_read_execution())
        .expect_err("the filtered scan registered its read execution");
}

// The connector filter names the columns of the frozen dynamic filters. It is
// complete and unconstrained, so a reader never waits on it.
#[test]
fn the_connector_filter_covers_only_the_dynamic_filter_columns() {
    let read = |filters| frozen_read("fixture", TupleDomain::all(), filters);
    let (_, assignments) = test_support::fixture_read();
    let filtered = read(vec![StaticScanDynamicFilter::new(7, Arc::from("v0"))]);
    let filter = complete_all_dynamic_filter(filtered.scan(), &assignments);
    assert_eq!(
        filter.columns_covered(),
        &BTreeSet::from([assignments[0].column().clone()])
    );
    assert!(filter.current_predicate().is_all());
    assert!(filter.is_complete());
    assert!(!filter.is_awaitable());
    assert!(!filter.is_blocked());

    // Neither an unfiltered read nor a filter on another variable covers `v0`.
    for filters in [
        vec![],
        vec![StaticScanDynamicFilter::new(7, Arc::from("v1"))],
    ] {
        let filter = complete_all_dynamic_filter(read(filters).scan(), &assignments);
        assert!(filter.columns_covered().is_empty());
    }
}

#[test]
fn dynamic_filters_that_do_not_match_the_consumer_bindings_are_refused_before_registration() {
    let layout = layout();
    let key = ScanMembershipKey::new(&layout);
    use crate::compiled_runtime_filter::CompiledRuntimeFilterBindingError as Refusal;
    let filtered = |filter_id| {
        recipe(&frozen_read(
            "fixture",
            TupleDomain::all(),
            vec![StaticScanDynamicFilter::new(filter_id, Arc::from("v0"))],
        ))
    };
    for (recipe, consumers, expected) in [
        // A dynamic filter no consumer site of the scan binds.
        (
            filtered(7),
            vec![],
            Refusal::MissingDynamicConsumer { filter: 7 },
        ),
        // A dynamic filter of another filter than the site's binding.
        (
            filtered(8),
            vec![key.consumer(3)],
            Refusal::MissingDynamicConsumer { filter: 8 },
        ),
        (
            filtered(7),
            vec![key.consumer(3), key.consumer(4)],
            Refusal::MultipleDynamicConsumers {
                filter: 7,
                count: 2,
            },
        ),
    ] {
        let runtime = test_support::connector_scan_runtime();
        let error = match bind_filtered(&runtime, &recipe, &consumers, &layout) {
            Ok(_) => panic!("the mismatched read must be refused"),
            Err(error) => error,
        };
        assert_eq!(error.scan_node(), Some(SCAN_NODE));
        assert_eq!(
            crate::execution_test_support::find_source::<Refusal>(&error),
            Some(&expected)
        );
        use novarocks_execution_types::failure::FailureProjection;
        assert_eq!(error.failure_fact(), expected.failure_fact());
        assert_unregistered(&runtime);
    }
}

#[test]
fn reads_a_compiled_scan_cannot_run_are_refused_before_registration() {
    let runtime = test_support::connector_scan_runtime();
    let narrow = StaticLayout::try_new(
        Arc::new(Schema::new(vec![public_schema().field(0).clone()])),
        Arc::from([SlotId::new(1)]),
    )
    .unwrap();
    let narrow = refusal(
        &runtime,
        &recipe(&frozen_read("fixture", TupleDomain::all(), vec![])),
        &narrow,
    );
    assert!(
        narrow.detail().contains("1 slots for 2 assignments"),
        "{narrow}"
    );
    assert_unregistered(&runtime);
}

/// The v2 bytes of a producer package `SELECT v0, v1 FROM t WHERE v0 > 7`
/// over the fixture connector, streaming to a Gather receiver. Returns the
/// bytes, receiver node and physical edge ordinal.
pub(crate) fn scan_producer_package() -> (Vec<u8>, u32, u32) {
    scan_producer_package_kind(ConnectorReadRelationKind::Table)
}

pub(crate) fn system_scan_producer_package() -> (Vec<u8>, u32, u32) {
    scan_producer_package_kind(ConnectorReadRelationKind::SystemTable)
}

fn scan_producer_package_kind(kind: ConnectorReadRelationKind) -> (Vec<u8>, u32, u32) {
    scan_package_for(frozen_read_kind(
        "fixture",
        TupleDomain::all(),
        vec![],
        kind,
    ))
}

pub(crate) fn scan_package_for(read: FrozenConnectorRead) -> (Vec<u8>, u32, u32) {
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_physical_plan::*;
    use novarocks_plan_codec::physical_package_v2::encode_fragment_package;

    use novarocks_scalar_types::EvaluationDemand;
    use prost::Message;

    const PRODUCER: FragmentId = FragmentId::new(1);
    const CONSUMER: FragmentId = FragmentId::new(2);
    const EDGE: EdgeId = EdgeId::new(5);
    const SCAN: NodeId = NodeId::new(10);
    const RECEIVER: NodeId = NodeId::new(20);
    let int64 = || ValueType::new(DataType::Int64, false);

    let draft = read.scan().recipe();
    let binding = draft.binding();
    let relation_payload = draft.relation().clone();
    let kind = relation_payload.kind();
    let version = read.public_facts().source().input_version().as_bytes();
    let selection = read.public_facts().source().selection_digest();
    let columns = draft
        .columns()
        .iter()
        .cloned()
        .map(|column_payload| ConnectorColumnReference { column_payload })
        .collect::<Vec<_>>();
    let mut builder = FragmentBuilder::new(PRODUCER);
    let connector = columns
        .iter()
        .map(|column| {
            builder
                .add_value(
                    int64(),
                    ValueOrigin::ConnectorField {
                        scan_node: SCAN,
                        field: column.clone(),
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    // Explicit fixture admission; these values are not production defaults.
    let constants =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        });
    let column = builder
        .unit(SCAN)
        .unwrap()
        .add(None, int64(), ExprKind::input(connector[0]))
        .unwrap();
    // The v2 encoder publishes literals only as checked constants: `7` is
    // the one row of its own pool.
    let pool = ConstantPoolId::new(7007);
    let literal = builder
        .unit(SCAN)
        .unwrap()
        .add(
            None,
            int64(),
            ExprKind::Constant(ConstantReference { pool, ordinal: 0 }),
        )
        .unwrap();
    let mut pools = novarocks_physical_plan::ConstantPools::empty();
    pools
        .insert(
            pool,
            ConstantPool::try_new(
                Arc::new(int64().try_to_field("literal").unwrap()),
                int64(),
                arrow::array::Array::to_data(&arrow::array::Int64Array::from(vec![7_i64])),
                constants,
                CompilePhase::Validate,
                &Unbounded,
            )
            .unwrap(),
        )
        .unwrap();
    let functions = crate::test_catalogue::scan_predicate();
    let comparison = novarocks_expression::testkit::add_catalogue_predicate(
        &functions,
        builder.unit(SCAN).unwrap(),
        &mut pools,
        novarocks_scalar_types::OperatorFunction::GreaterThan,
        vec![column, literal],
    )
    .unwrap();
    let residual = builder
        .unit(SCAN)
        .unwrap()
        .root(comparison, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    builder
        .add_scan(
            SCAN,
            NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(if kind == ConnectorReadRelationKind::SystemTable {
                    Relation::Metadata(MetadataRelation {
                        read: ConnectorReadReference {
                            binding: binding.clone(),
                            input_version: ExactInputVersion::try_new(version).unwrap(),
                            relation: relation_payload,
                        },

                        selection_digest: selection,
                        schema: columns
                            .iter()
                            .map(|column| RelationField {
                                column: column.clone(),
                                ty: int64(),
                            })
                            .collect(),
                        provided_properties: PhysicalProperties {
                            local: novarocks_physical_plan::LocalLayout::Unknown,
                            distribution: Distribution::Unconstrained,
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ordering: Box::default(),
                        },
                        kind: MetadataRelationKind::try_new("fixture.metadata").unwrap(),
                        coverage_evidence: FIXTURE_METADATA_COVERAGE.into(),
                    })
                } else {
                    Relation::Data(DataRelation {
                        read: ConnectorReadReference {
                            binding: binding.clone(),
                            input_version: ExactInputVersion::try_new(version).unwrap(),
                            relation: relation_payload,
                        },

                        selection_digest: selection,
                        schema: columns
                            .iter()
                            .map(|column| RelationField {
                                column: column.clone(),
                                ty: int64(),
                            })
                            .collect(),
                        provided_properties: PhysicalProperties {
                            local: novarocks_physical_plan::LocalLayout::Unknown,
                            distribution: Distribution::Unconstrained,
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ordering: Box::default(),
                        },
                    })
                }),
                connector_outputs: columns
                    .iter()
                    .cloned()
                    .zip(connector.iter().copied())
                    .collect(),
                residuals: Box::from([residual]),
            },
            connector.clone().into_boxed_slice(),
        )
        .unwrap();
    let dop = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    let ports = builder.node_ports(SCAN).unwrap();
    let draft = builder.take_unit_builder(SCAN).unwrap();
    let unit = novarocks_expression::testkit::seal_catalogue_fixture(
        &functions,
        draft,
        ports,
        &pools,
        &novarocks_scalar_types::SemanticParameters::default(),
        &Unbounded,
    );
    builder.install_unit(SCAN, Arc::new(unit)).unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in pools.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(
        builder
            .finish_definition(
                SCAN,
                FragmentSink::Stream { edge: EDGE },
                dop,
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    let mut consumer = FragmentBuilder::new(CONSUMER);
    let imports = connector
        .iter()
        .map(|&source| {
            let imported = consumer
                .add_value(
                    int64(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: source,
                    },
                )
                .unwrap();
            (source, imported)
        })
        .collect::<Vec<_>>();
    let received = imports
        .iter()
        .map(|(_, imported)| *imported)
        .collect::<Box<[_]>>();
    consumer
        .add_exchange_source(
            RECEIVER,
            EDGE,
            imports.clone().into_boxed_slice(),
            received.clone(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    plan.add_fragment(
        consumer
            .finish_definition(
                RECEIVER,
                FragmentSink::Result,
                dop,
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.add_edge(Edge {
        merge_keys: None,
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: PRODUCER,
            projection: connector.clone().into_boxed_slice(),
        },
        destination: EdgeDestination {
            fragment: CONSUMER,
            node: RECEIVER,
            receive_mapping: imports.into_boxed_slice(),
        },
        // Gather: the edge places every row on one destination.
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        fragment: CONSUMER,
        output: OutputPort {
            node: RECEIVER,
            columns: received.clone(),
        },
        fields: received
            .iter()
            .zip(["v0", "v1"])
            .map(|(value, name)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: name.into(),
                alias: None,
                value: *value,
                ty: int64(),
            })
            .collect(),
    })
    .unwrap();
    let plan = plan.finish_observed(&Unbounded).unwrap();

    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        // Include the original scan carrier and the additional physical
        // references to its relation and columns in this fixture invoice.
        let source_bytes = (64usize << 20)
            .checked_add(read.retained_bytes().checked_mul(4).unwrap())
            .unwrap();
        admissions.insert(
            id,
            FragmentPackageAdmission {
                source_retained_bytes: source_bytes,
                property_projection_limits: PropertyProofProjectionLimits {
                    max_request_bytes: source_bytes,
                    max_coexisting_bytes: source_bytes.checked_mul(4).unwrap(),
                    max_projection_work: source_bytes,
                },
            },
        );
    }
    let scans = BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]);
    let mut packages =
        extract_fragment_packages(&plan, &scans, &BTreeMap::new(), &admissions, &Unbounded)
            .unwrap();
    let package = packages.remove(&PRODUCER).unwrap();
    let bytes = encode_fragment_package(&package, &Unbounded)
        .expect("v2 bytes")
        .encode_to_vec();
    (bytes, RECEIVER.get(), EDGE.get())
}

// Reuses the actual admitted-binding fixture and public Worker owner, without
// another fake registry. Refusal must preserve the first exact capability.
#[test]
fn duplicate_read_registration_keeps_the_original_capability() {
    use crate::read_attempt::{ReadExecutionRegistrationError, TaskReadBindingRegistry};
    let context = TaskReadBindingRegistry::new();
    let first = test_support::installed_read_execution();
    let original = first.page_source_provider_factory();
    let second = test_support::installed_read_execution();
    assert!(!Arc::ptr_eq(
        &original,
        &second.page_source_provider_factory()
    ));
    context.register(SCAN_NODE, first).expect("first binding");
    assert!(
        context.resolve(SCAN_NODE).is_none(),
        "unpublished bindings remain private"
    );
    assert_eq!(
        context.register(SCAN_NODE, second),
        Err(ReadExecutionRegistrationError::Duplicate {
            plan_node_id: SCAN_NODE
        })
    );
    context.publish();
    let resolved = context.resolve(SCAN_NODE).expect("published original");
    assert!(Arc::ptr_eq(
        &original,
        &resolved.page_source_provider_factory()
    ));
}
