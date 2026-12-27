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

use arrow_schema::{DataType, Field};
use arrow_schema::{Schema, SchemaRef};
use novarocks_local_program::arrow_metadata_owner::FieldMetadataOrigins;
use novarocks_local_program::testkit::{
    OriginalControl, causes,
    layout::{complete, pure_request, typed_fixture, value},
};
use novarocks_local_program::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_scalar_types::{TypedValueBinding, ValueTypeStorageLifetime};
use novarocks_scalar_types::{ValueKind, ValueLayout, ValueLogicalType, ValueTypeStorageHold};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
struct Hold(Arc<AtomicUsize>);
impl ValueTypeStorageHold for Hold {}
impl Drop for Hold {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn held(exits: &Arc<AtomicUsize>) -> ValueTypeStorageLifetime {
    ValueTypeStorageLifetime::held(Arc::new(Hold(exits.clone())))
}
fn list_json() -> TypedValueBinding {
    let storage = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let root = ValueTypeRef::try_new(ValueKind::List(item), false, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(
        &DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true))),
        storage,
    )
    .unwrap();
    TypedValueBinding::try_new(root, layout).unwrap()
}
fn schema(binding: &TypedValueBinding) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "output_alias",
        binding.data_type().clone(),
        binding.nullable(),
    )]))
}

#[test]
fn explicit_binding_preserves_nested_domain_with_empty_metadata_and_original_storage() {
    let exits = Arc::new(AtomicUsize::new(0));
    let binding = list_json();
    let source = schema(&binding);
    let mut requests = Vec::new();
    let layout = StaticLayout::try_new_typed_for_compile(
        source,
        Arc::from([SlotId::new(7)]),
        vec![(binding.clone(), Some(12))],
        held(&exits),
        |layout| {
            requests.push(layout);
            Ok(())
        },
        &Control,
    )
    .unwrap();
    assert!(layout.is_typed());
    assert_eq!(requests.len(), 4);
    assert_eq!(layout.value_binding(SlotId::new(7)).unwrap(), &binding);
    assert_eq!(layout.slot_metadata_at(0).unwrap().1, Some(12));
    assert_eq!(
        layout
            .value_binding_at(0)
            .unwrap()
            .value_type()
            .child_type_at(0)
            .unwrap()
            .domain(),
        Some(ValueLogicalType::Json)
    );
    assert!(layout.value_binding(SlotId::new(99)).is_none());
    let retained = layout.clone();
    drop(layout);
    assert_eq!(exits.load(Ordering::SeqCst), 0);
    drop(retained);
    assert_eq!(exits.load(Ordering::SeqCst), 1);
}

#[test]
fn typed_projection_shares_fields_and_types_without_retaining_the_parent_schema() {
    let source_exits = Arc::new(AtomicUsize::new(0));
    let projection_exits = Arc::new(AtomicUsize::new(0));
    let binding = list_json();
    let source_schema = schema(&binding);
    let weak = Arc::downgrade(&source_schema);
    let original_field = source_schema.fields()[0].clone();
    let layout = StaticLayout::try_new_typed_for_compile(
        source_schema,
        Arc::from([SlotId::new(7)]),
        vec![(binding.clone(), None)],
        held(&source_exits),
        |_| Ok(()),
        &Control,
    )
    .unwrap();
    assert!(matches!(
        layout.project_by_slots(&[SlotId::new(7)]),
        Err(LayoutError::TypedProjectionRequiresOwner)
    ));
    let projected = layout
        .project_by_slots_typed_for_compile(
            &[SlotId::new(7)],
            held(&projection_exits),
            |_| Ok(()),
            &Control,
        )
        .unwrap();
    assert!(Arc::ptr_eq(
        &original_field,
        &projected.schema().fields()[0]
    ));
    assert!(
        projected
            .value_binding_at(0)
            .unwrap()
            .value_type()
            .shares_storage(binding.value_type())
    );
    drop(original_field);
    drop(layout);
    assert!(weak.upgrade().is_none());
    assert_eq!(source_exits.load(Ordering::SeqCst), 0);
    drop(projected);
    assert_eq!(source_exits.load(Ordering::SeqCst), 1);
    assert_eq!(projection_exits.load(Ordering::SeqCst), 1);
}

#[test]
fn typed_constructor_refuses_duplicate_slots_annotations_and_null_contract_conflicts() {
    let binding = list_json();
    let field = Field::new("alias", binding.data_type().clone(), false);
    let duplicate = StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(vec![field.clone(), field.clone()])),
        Arc::from([SlotId::new(7), SlotId::new(7)]),
        vec![(binding.clone(), None), (binding.clone(), None)],
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    );
    assert!(matches!(
        duplicate,
        Err(LayoutCompileError::Layout(LayoutError::DuplicateSlot))
    ));
    for invalid in [
        field.clone().with_nullable(true),
        field
            .clone()
            .with_metadata(std::collections::HashMap::<String, String>::from([(
                "provider".into(),
                "source".into(),
            )])),
    ] {
        let result = StaticLayout::try_new_typed_for_compile(
            Arc::new(Schema::new(vec![invalid])),
            Arc::from([SlotId::new(7)]),
            vec![(binding.clone(), None)],
            ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
            &Control,
        );
        assert!(matches!(
            result,
            Err(LayoutCompileError::Layout(
                LayoutError::ValueBindingMismatch
            ))
        ));
    }
    let mut spare = std::collections::HashMap::with_capacity(8);
    spare.insert("provider".to_owned(), "source".to_owned());
    spare.clear();
    let result = StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(vec![field.with_metadata(spare)])),
        Arc::from([SlotId::new(7)]),
        vec![(binding, None)],
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    );
    let layout = result.unwrap();
    assert!(layout.schema().field(0).metadata().as_arc().is_none());
}

#[test]
fn typed_request_refusal_stops_before_subsequent_construction_and_drops_new_hold() {
    for stop in 1..=4 {
        let exits = Arc::new(AtomicUsize::new(0));
        let binding = list_json();
        let mut requests = 0;
        let result = StaticLayout::try_new_typed_for_compile(
            schema(&binding),
            Arc::from([SlotId::new(7)]),
            vec![(binding, None)],
            held(&exits),
            |_| {
                requests += 1;
                if requests == stop {
                    Err(CompileControlError::ResourceExhausted.into())
                } else {
                    Ok(())
                }
            },
            &Control,
        );
        assert!(matches!(
            result,
            Err(LayoutCompileError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(requests, stop);
        assert_eq!(exits.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn sparse_slot_index_preserves_occurrence_order_and_wide_projection_lookups() {
    let binding = list_json();
    let fields = (0..512)
        .map(|_| Field::new("a", binding.data_type().clone(), false))
        .collect::<Vec<_>>();
    let slots = (0..512)
        .rev()
        .map(|n| SlotId::new(10 + n * 31))
        .collect::<Vec<_>>();
    let typed = StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(fields)),
        Arc::from(slots.clone()),
        vec![(binding, None); slots.len()],
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    )
    .unwrap();
    let wanted = [slots[400], slots[3], slots[250]];
    let projected = typed
        .project_by_slots_typed_for_compile(
            &wanted,
            ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
            &Control,
        )
        .unwrap();
    assert_eq!(projected.slots(), &wanted);
    for slot in wanted {
        assert!(projected.value_binding(slot).is_some());
    }
}

fn typed_projection(
    source: &StaticLayout,
    slots: &[SlotId],
    control: &dyn PureCompileControl,
) -> Result<StaticLayout, LayoutCompileError> {
    let mut requested = 0;
    source.project_by_slots_typed_for_compile(
        slots,
        ValueTypeStorageLifetime::pure(),
        |layout| pure_request(&mut requested, layout),
        control,
    )
}

#[test]
fn projection_keeps_exact_field_arcs_and_derives_only_known_schema_metadata() {
    use novarocks_local_program::arrow_metadata_owner::{ArrowMetadataOwner, MetadataOwnerLimits};
    let limits = MetadataOwnerLimits {
        entries: 1,
        construction_bytes: 4096,
    };
    let first = ArrowMetadataOwner::try_new(vec![], limits)
        .unwrap()
        .into_field("a".into(), DataType::Int64, false);
    let second = ArrowMetadataOwner::try_new(vec![("source".into(), "known".into())], limits)
        .unwrap()
        .into_field("b".into(), DataType::Utf8, true);
    let top = ArrowMetadataOwner::try_new(vec![("schema".into(), "known".into())], limits)
        .unwrap()
        .into_schema(vec![Arc::clone(first.field()), Arc::clone(second.field())].into());
    let bare = StaticLayout::try_new(
        Arc::clone(top.schema()),
        Arc::from([SlotId::new(1), SlotId::new(2)]),
    )
    .unwrap();
    let source = bare
        .clone()
        .with_metadata_origins(
            FieldMetadataOrigins::try_new(vec![first, second], 2).unwrap(),
            Some(top),
        )
        .unwrap();
    bind_result(&bare, &source, &Control).unwrap();
    let projected = source.project_by_slots(&[SlotId::new(2)]).unwrap();
    assert!(Arc::ptr_eq(
        &source.schema().fields()[1],
        &projected.schema().fields()[0]
    ));
    assert!(!Arc::ptr_eq(source.schema(), projected.schema()));
    assert_eq!(source.schema().metadata(), projected.schema().metadata());
    assert!(
        projected
            .schema_metadata_origin()
            .unwrap()
            .backing_bytes_for(projected.schema())
            .is_some()
    );
    assert!(
        source
            .schema_metadata_origin()
            .unwrap()
            .backing_bytes_for(projected.schema())
            .is_none()
    );
    let unknown = bare.project_by_slots(&[SlotId::new(2)]).unwrap();
    assert!(unknown.field_metadata_origins().is_none());
    assert!(unknown.schema_metadata_origin().is_none());
    bind_result(&unknown, &projected, &Control).unwrap();
    // Equal values in a new allocation cannot borrow the original receipt.
    let independent = StaticLayout::try_new(
        Arc::new(source.schema().as_ref().clone()),
        Arc::from(source.slots()),
    )
    .unwrap();
    assert_eq!(
        independent
            .with_metadata_origins(
                source.field_metadata_origins().unwrap().clone(),
                source.schema_metadata_origin().cloned()
            )
            .unwrap_err(),
        LayoutError::MetadataOwnerConflict
    );
}

#[test]
fn rejects_layout_that_cannot_bind_columns_exactly() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    assert_eq!(
        StaticLayout::try_new(Arc::clone(&schema), Arc::from([SlotId::new(1)])).unwrap_err(),
        LayoutError::ArityMismatch
    );
    assert_eq!(
        StaticLayout::try_new(schema, Arc::from([SlotId::new(1), SlotId::new(1)])).unwrap_err(),
        LayoutError::DuplicateSlot
    );
}

fn bind_result(
    output: &StaticLayout,
    required: &StaticLayout,
    control: &dyn PureCompileControl,
) -> Result<LocalProgramGraph, ProgramCompileError> {
    let node = ProgramNodeId::new(0);
    LocalProgramGraph::try_new_with_sink_for_compile(
        vec![ProgramNode::new_local(
            node,
            vec![],
            ProgramNodeKind::ExchangeSource {
                runtime_filters: vec![].into(),
                hash_partition_exprs: vec![],
            },
            output.clone(),
        )],
        node,
        &[],
        novarocks_local_program::testkit::program::profile(),
        BindingRequirements::try_new(vec![
            BindingRequirement::ExchangeInput {
                node,
                layout: output.clone(),
                order: ExchangeInputOrder::Unordered,
                role: ProgramOutputRole::Relational,
                delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            },
            BindingRequirement::ResultSink {
                layout: required.clone(),
            },
        ])
        .unwrap(),
        Some(StaticSinkProgram::Result),
        control,
    )
}

fn rejects_result(output: &StaticLayout, required: &StaticLayout) {
    assert!(matches!(
        bind_result(output, required, &Control),
        Err(ProgramCompileError::Program(
            LocalProgramError::InvalidRequirement
        ))
    ));
}

#[test]
fn result_binding_checks_each_ordered_slot_and_complete_domain_with_shared_schema() {
    fn layout(
        schema: SchemaRef,
        slots: [u32; 3],
        last: ValueKind,
        unique: Option<i32>,
    ) -> StaticLayout {
        let binding = |kind| complete(value(kind, true), &DataType::FixedSizeBinary(16));
        typed_fixture(
            schema,
            slots.map(SlotId::new).into(),
            vec![
                (
                    binding(ValueKind::Scalar(DataType::FixedSizeBinary(16))),
                    None,
                ),
                (
                    binding(ValueKind::Nominal(ValueLogicalType::LargeInt)),
                    Some(5),
                ),
                (binding(last), unique),
            ],
            &Control,
        )
        .unwrap()
    }
    let schema = || {
        Arc::new(Schema::new(
            ["a", "b", "c"]
                .map(|name| Field::new(name, DataType::FixedSizeBinary(16), true))
                .to_vec(),
        ))
    };
    let slots = [9, u32::MAX, 1];
    let uuid = || ValueKind::Nominal(ValueLogicalType::Uuid);
    let first = layout(schema(), slots, uuid(), Some(7));
    let equivalent = layout(schema(), slots, uuid(), Some(7));
    assert!(!Arc::ptr_eq(first.schema(), equivalent.schema()));
    bind_result(&first, &equivalent, &Control).unwrap();
    assert!(first.typed_projection_matches(&[], &equivalent).unwrap());
    let shared = first.schema();
    for wrong in [
        layout(shared.clone(), [9, 1, u32::MAX], uuid(), Some(7)),
        layout(shared.clone(), slots, uuid(), Some(8)),
        layout(shared.clone(), slots, uuid(), None),
        layout(
            shared.clone(),
            slots,
            ValueKind::Nominal(ValueLogicalType::LargeInt),
            Some(7),
        ),
        layout(
            shared.clone(),
            slots,
            ValueKind::Scalar(DataType::FixedSizeBinary(16)),
            Some(7),
        ),
    ] {
        assert!(Arc::ptr_eq(first.schema(), wrong.schema()));
        rejects_result(&first, &wrong);
        assert!(
            !first
                .typed_projection_matches(first.slots(), &wrong)
                .unwrap()
        );
    }
    let missing = StaticLayout::try_new(shared.clone(), first.slots().into()).unwrap();
    rejects_result(&first, &missing);
}

#[test]
fn independent_result_checks_schema_metadata_and_nested_fields_in_place() {
    let layout = |metadata: &str, field: &str, nested: &str, nullable| {
        let item = Field::new(nested, DataType::Int64, nullable).with_metadata(
            std::collections::HashMap::from([("source".to_string(), field.to_string())]),
        );
        StaticLayout::try_new(
            Arc::new(Schema::new_with_metadata(
                vec![Field::new("values", DataType::List(Arc::new(item)), false)],
                std::collections::HashMap::from([("provider".to_string(), metadata.to_owned())]),
            )),
            Arc::from([SlotId::new(25)]),
        )
        .unwrap()
    };
    let tag = "t".repeat(4097);
    let source = layout(&tag, "s", "item", false);
    let same = layout(&tag, "s", "item", false);
    let baseline = OriginalControl::default();
    bind_result(&source, &same, &baseline).unwrap();
    let trace = baseline.trace.lock().unwrap().clone();
    let quantum = trace.iter().position(|(_, units)| *units == 256).unwrap();
    for cause in causes() {
        let stop = OriginalControl {
            stop: Some((quantum, cause.clone())),
            ..Default::default()
        };
        assert!(
            matches!(bind_result(&source, &same, &stop), Err(ProgramCompileError::Control(actual)) if actual == cause)
        );
        assert_eq!(stop.trace.lock().unwrap().as_slice(), &trace[..=quantum]);
    }
    for wrong in [
        layout(&tag.replace('t', "u"), "s", "item", false),
        layout(&tag, "other", "item", false),
        layout(&tag, "s", "renamed", false),
        layout(&tag, "s", "item", true),
    ] {
        rejects_result(&source, &wrong);
    }
}

#[test]
fn sink_projection_keeps_slot_order_and_rejects_unknown_slot() {
    let source = StaticLayout::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ])),
        Arc::from([SlotId::new(1), SlotId::new(2)]),
    )
    .unwrap();
    let projected = source.project_by_slots(&[SlotId::new(2)]).unwrap();
    assert_eq!(projected.slots(), &[SlotId::new(2)]);
    assert_eq!(projected.schema().field(0).name(), "b");
    bind_result(&source, &source.project_by_slots(&[]).unwrap(), &Control).unwrap();
    assert_eq!(
        source.project_by_slots(&[SlotId::new(3)]).unwrap_err(),
        LayoutError::UnknownSlot
    );
}

#[test]
fn projection_keeps_exact_nested_slot_metadata() {
    let original_source = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, true),
    ]));
    let nested = value(
        ValueKind::List(value(
            ValueKind::Nominal(ValueLogicalType::Percentile),
            true,
        )),
        true,
    );
    let nested_carrier = DataType::List(Arc::new(Field::new("item", DataType::Binary, true)));
    let facts = vec![
        (
            complete(value(ValueKind::String, true), &DataType::Utf8),
            None,
        ),
        (complete(nested.clone(), &nested_carrier), Some(9)),
    ];
    let control = OriginalControl::default();
    let slots: Arc<[SlotId]> = Arc::from([SlotId::new(1), SlotId::new(2)]);
    // The old source carrier is preserved independently. It cannot stand
    // in for these explicit String/List<Percentile> execution declarations.
    assert!(matches!(
        typed_fixture(
            original_source.clone(),
            slots.clone(),
            facts.clone(),
            &control
        ),
        Err(LayoutCompileError::Layout(
            LayoutError::ValueBindingMismatch
        ))
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", nested_carrier, true),
    ]));
    let source = typed_fixture(schema, slots, facts, &control).unwrap();
    let projected = typed_projection(&source, &[SlotId::new(2)], &control).unwrap();
    assert_eq!(projected.slot_metadata_at(0), Some((&nested, Some(9))));
    assert!(
        source
            .typed_projection_matches(&[SlotId::new(2)], &projected)
            .unwrap()
    );
    let all = typed_projection(&source, &[], &control).unwrap();
    bind_result(&source, &all, &control).unwrap();
    assert_eq!(original_source.field(0).data_type(), &DataType::Int64);
    assert!(!original_source.field(0).is_nullable());
    assert_eq!(original_source.field(1).data_type(), &DataType::Utf8);
    assert!(original_source.field(1).is_nullable());
}

fn wide_layout_input(count: u32) -> (SchemaRef, Arc<[SlotId]>) {
    let fields = (0..count)
        .map(|index| Field::new(format!("v{index}"), DataType::Int64, false))
        .collect::<Vec<_>>();
    let slots = (0..count).map(SlotId::new).collect::<Vec<_>>();
    (Arc::new(Schema::new(fields)), Arc::from(slots))
}

#[test]
fn compile_layout_preserves_projection_schema_and_known_absence() {
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("provider".to_string(), "exact-source".to_string());
    let original_source = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true).with_metadata(metadata.clone()),
        ],
        metadata.clone(),
    ));
    let slots: Arc<[SlotId]> = Arc::from([SlotId::new(9), SlotId::new(3)]);
    let nested = value(
        ValueKind::List(value(ValueKind::Nominal(ValueLogicalType::Json), true)),
        true,
    );
    let carrier = DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, true)));
    let facts = vec![
        (
            complete(value(ValueKind::String, true), &DataType::Utf8),
            None,
        ),
        (complete(nested.clone(), &carrier), Some(17)),
    ];
    let control = OriginalControl::default();
    assert!(matches!(
        typed_fixture(
            original_source.clone(),
            slots.clone(),
            facts.clone(),
            &control
        ),
        Err(LayoutCompileError::Layout(
            LayoutError::ValueBindingMismatch
        ))
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", carrier, true),
    ]));
    let legacy = typed_fixture(
        schema.clone(),
        slots.clone(),
        facts.clone(),
        &OriginalControl::default(),
    )
    .unwrap();
    let checked = typed_fixture(schema.clone(), slots.clone(), facts, &control).unwrap();
    assert!(Arc::ptr_eq(checked.schema(), &schema));
    bind_result(&checked, &legacy, &control).unwrap();
    let projected = typed_projection(&checked, &[SlotId::new(3)], &control).unwrap();
    assert_eq!(projected.slots(), &[SlotId::new(3)]);
    assert_eq!(projected.schema().field(0), schema.field(1));
    assert_eq!(projected.schema().metadata(), schema.metadata());
    assert!(projected.schema().metadata().as_arc().is_none());
    assert!(projected.schema().field(0).metadata().as_arc().is_none());
    assert_eq!(projected.slot_metadata_at(0), Some((&nested, Some(17))));
    assert!(
        legacy
            .typed_projection_matches_for_compile(&[SlotId::new(3)], &projected, &control)
            .unwrap()
    );
    let unknown = StaticLayout::try_new_for_compile(schema, slots, &control).unwrap();
    assert!(!unknown.has_exact_slot_metadata());
    rejects_result(&checked, &unknown);
    assert_eq!(original_source.field(0).data_type(), &DataType::Int64);
    assert!(!original_source.field(0).is_nullable());
    assert_eq!(original_source.field(1).metadata(), &metadata);
    assert_eq!(original_source.metadata(), &metadata);
    assert!(
        control
            .trace
            .lock()
            .unwrap()
            .iter()
            .all(|(phase, units)| *phase == CompilePhase::LowerProgram && *units <= 256)
    );
}

#[test]
fn compile_layout_all_entry_points_refuse_original_control_before_work() {
    let (schema, slots) = wide_layout_input(1);
    let layout = StaticLayout::try_new(schema.clone(), slots.clone()).unwrap();
    for cause in causes() {
        for entry in 0..3 {
            let control = OriginalControl {
                trace: Default::default(),
                stop: Some((0, cause.clone())),
            };
            let result = match entry {
                0 => StaticLayout::try_new_for_compile(schema.clone(), slots.clone(), &control)
                    .map(|_| ()),
                1 => typed_fixture(
                    schema.clone(),
                    slots.clone(),
                    vec![(
                        complete(
                            value(ValueKind::Scalar(DataType::Int64), false),
                            &DataType::Int64,
                        ),
                        None,
                    )],
                    &control,
                )
                .map(|_| ()),
                _ => layout
                    .project_by_slots_for_compile(&[], &control)
                    .map(|_| ()),
            };
            assert_eq!(result, Err(LayoutCompileError::Control(cause.clone())));
            assert_eq!(
                *control.trace.lock().unwrap(),
                vec![(CompilePhase::LowerProgram, 0)]
            );
        }
    }
}

#[test]
fn compile_layout_slot_work_refuses_at_quantum_without_publication_or_recheck() {
    let (schema, slots) = wide_layout_input(300);
    let baseline = OriginalControl::default();
    let layout =
        StaticLayout::try_new_for_compile(schema.clone(), slots.clone(), &baseline).unwrap();
    assert_eq!(layout.slots().len(), 300);
    let trace = baseline.trace.lock().unwrap().clone();
    assert_eq!(trace[1], (CompilePhase::LowerProgram, 256));
    assert!(trace.last().unwrap().1 > 0 && trace.last().unwrap().1 < 256);
    for cause in causes() {
        for at in [1, trace.len() - 1] {
            let control = OriginalControl {
                trace: Default::default(),
                stop: Some((at, cause.clone())),
            };
            assert!(
                matches!(StaticLayout::try_new_for_compile(schema.clone(), slots.clone(), &control), Err(LayoutCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn compile_layout_ordinary_error_tail_preserves_typed_control_priority() {
    use std::error::Error;
    assert!(
        LayoutCompileError::Layout(LayoutError::UnknownSlot)
            .source()
            .unwrap()
            .downcast_ref::<LayoutError>()
            .is_some()
    );
    assert_eq!(
        LayoutCompileError::Control(CompileControlError::Cancelled)
            .source()
            .unwrap()
            .downcast_ref::<CompileControlError>(),
        Some(&CompileControlError::Cancelled)
    );
    let (schema, slots) = wide_layout_input(1);
    let baseline = OriginalControl::default();
    assert!(matches!(
        StaticLayout::try_new_for_compile(schema.clone(), Arc::from([]), &baseline),
        Err(LayoutCompileError::Layout(LayoutError::ArityMismatch))
    ));
    assert_eq!(
        *baseline.trace.lock().unwrap(),
        vec![
            (CompilePhase::LowerProgram, 0),
            (CompilePhase::LowerProgram, 1)
        ]
    );
    let layout = StaticLayout::try_new(schema.clone(), slots).unwrap();
    let ordinary = OriginalControl::default();
    assert!(matches!(
        layout.project_by_slots_for_compile(&[SlotId::new(99)], &ordinary),
        Err(LayoutCompileError::Layout(LayoutError::UnknownSlot))
    ));
    let trace = ordinary.trace.lock().unwrap().clone();
    for cause in causes() {
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((1, cause.clone())),
        };
        assert!(
            matches!(StaticLayout::try_new_for_compile(schema.clone(), Arc::from([]), &control), Err(LayoutCompileError::Control(actual)) if actual == cause)
        );
        assert_eq!(
            *control.trace.lock().unwrap(),
            *baseline.trace.lock().unwrap()
        );
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((trace.len() - 1, cause.clone())),
        };
        assert!(
            matches!(layout.project_by_slots_for_compile(&[SlotId::new(99)], &control), Err(LayoutCompileError::Control(actual)) if actual == cause)
        );
        assert_eq!(*control.trace.lock().unwrap(), trace);
    }
}

#[test]
fn compile_layout_empty_projection_still_observes_completion() {
    let (schema, slots) = wide_layout_input(1);
    let layout = StaticLayout::try_new(schema, slots).unwrap();
    for cause in causes() {
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((1, cause.clone())),
        };
        assert!(
            matches!(layout.project_by_slots_for_compile(&[], &control), Err(LayoutCompileError::Control(actual)) if actual == cause)
        );
        assert_eq!(
            *control.trace.lock().unwrap(),
            vec![
                (CompilePhase::LowerProgram, 0),
                (CompilePhase::LowerProgram, 0)
            ]
        );
    }
}

#[test]
fn list_projection_reads_each_requested_slot_from_its_original_column() {
    use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, types::Int64Type};
    let child = value(ValueKind::Scalar(DataType::Int64), true);
    let carrier = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let binding = complete(value(ValueKind::List(child), false), &carrier);
    let fields = ["first", "middle", "last"].map(|name| Field::new(name, carrier.clone(), false));
    let slots = [6, 23, 81].map(SlotId::new);
    let source = typed_fixture(
        Arc::new(Schema::new(fields.to_vec())),
        slots.into(),
        vec![(binding.clone(), None); 3],
        &Control,
    )
    .unwrap();
    let arrays = [1, 2, 3].map(|value| {
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some([
            Some(value),
        ])])) as ArrayRef
    });
    let batch = RecordBatch::try_new(source.schema().clone(), arrays.to_vec()).unwrap();
    for (columns, expected) in [
        (vec![slots[2], slots[0]], vec![3, 1]),
        (vec![slots[2], slots[1], slots[0]], vec![3, 2, 1]),
        (vec![], vec![1, 2, 3]),
    ] {
        let projected = typed_projection(&source, &columns, &Control).unwrap();
        assert!(
            source
                .typed_projection_matches(&columns, &projected)
                .unwrap()
        );
        let indices = projected
            .slots()
            .iter()
            .map(|slot| slots.iter().position(|actual| actual == slot).unwrap())
            .collect::<Vec<_>>();
        let output = batch.project(&indices).unwrap();
        assert_eq!(output.schema(), *projected.schema());
        let actual = output
            .columns()
            .iter()
            .map(|column| {
                let list = column.as_any().downcast_ref::<ListArray>().unwrap();
                let item = list.value(0);
                let numbers = item.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(numbers.values().len(), 1);
                numbers.value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
    assert!(matches!(
        typed_projection(&source, &[slots[0], slots[0]], &Control),
        Err(LayoutCompileError::Layout(LayoutError::DuplicateSlot))
    ));
    for wrong in [
        Field::new("last", DataType::Utf8, false),
        Field::new(
            "last",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            fields[0].clone(),
            fields[1].clone(),
            wrong,
        ]));
        assert!(matches!(
            typed_fixture(
                schema,
                slots.into(),
                vec![(binding.clone(), None); 3],
                &Control
            ),
            Err(LayoutCompileError::Layout(
                LayoutError::ValueBindingMismatch
            ))
        ));
    }
}

#[test]
fn a_single_overdeep_value_is_rejected_at_its_type_constructor() {
    use novarocks_scalar_types::{ExecutionValueTypeError, MAX_VALUE_TYPE_DEPTH};
    let mut item = value(ValueKind::String, true);
    for _ in 1..MAX_VALUE_TYPE_DEPTH {
        item = value(ValueKind::List(item), true);
    }
    assert!(matches!(
        ValueTypeRef::try_new(
            ValueKind::List(item),
            true,
            ValueTypeStorageLifetime::pure()
        ),
        Err(ExecutionValueTypeError::Depth)
    ));
}
