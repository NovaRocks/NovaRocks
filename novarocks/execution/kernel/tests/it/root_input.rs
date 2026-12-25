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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, LargeBinaryArray, ListArray, StringArray, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields, Int32Type};
use arrow::record_batch::RecordBatch;
use novarocks_execution::exec::chunk::{Chunk, ChunkSchema, ChunkSchemaRef, ChunkSlotSchema};
use novarocks_execution::exec::operators::RootResultSinkOperatorFactory;
use novarocks_execution::exec::pipeline::driver::{Driver, DriverState};
use novarocks_execution::exec::pipeline::driver_step::DriverStep;
use novarocks_execution::exec::pipeline::input::PreparedInput;
use novarocks_execution::exec::pipeline::operator::{
    InputEncodingPolicy, Operator, OperatorLifecycle,
};
use novarocks_execution::exec::pipeline::operator_factory::OperatorFactory;
use novarocks_execution::exec::pipeline::shape::{
    SinkKernel, SinkStep, Source, SourceKernel, SourceStart, Transform,
};
use novarocks_execution::exec::pipeline::step::{NextStep, StepResult};
use novarocks_execution::runtime::layout_probe::LayoutProbe;
use novarocks_execution::runtime::observable::Observable;
use novarocks_execution::runtime::profile::{OperatorProfiles, Profiler};
use novarocks_execution::runtime::runtime_state::RuntimeState;
use novarocks_execution::runtime::task::ExecutionResult;
use novarocks_execution::runtime::task::io::{RootInputGate, RootResultWriter, RootWriterStep};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::arrow_logical_type::{LogicalType, field_with_logical_type};

type Received = Arc<Mutex<Option<Chunk>>>;

struct OneChunkSource {
    chunk: Option<Chunk>,
}

impl OperatorLifecycle for OneChunkSource {
    fn name(&self) -> &str {
        "OriginalCarrierSource"
    }
}
impl SourceKernel for OneChunkSource {
    fn start(&self) -> SourceStart {
        if self.chunk.is_some() {
            SourceStart::Ready
        } else {
            SourceStart::Finished
        }
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(self.chunk.take(), NextStep::Finished, 0))
    }
}

/// Keeps the batch it was handed.
struct KeepingWriter {
    received: Received,
    arrays: Vec<std::sync::Weak<dyn arrow::array::Array>>,
    schema: ChunkSchemaRef,
    finished: bool,
}

struct OrdinaryReceiver {
    received: Received,
}
impl OperatorLifecycle for OrdinaryReceiver {
    fn name(&self) -> &str {
        "OrdinaryReceiver"
    }
}
impl InputEncodingPolicy for OrdinaryReceiver {}
impl SinkKernel for OrdinaryReceiver {
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        assert_eq!(chunk.columns()[0].data_type(), &DataType::Utf8);
        let mut slot = self.received.lock().unwrap();
        assert!(
            slot.is_none(),
            "the finite source delivers exactly one input"
        );
        let rows = chunk.len() as u64;
        *slot = Some(chunk);
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }
}

impl RootResultWriter for KeepingWriter {
    fn start(&mut self) {}
    fn gate(&mut self) -> ExecutionResult<RootInputGate> {
        Ok(RootInputGate::Open)
    }
    fn accept(&mut self, chunk: Chunk) -> ExecutionResult<()> {
        assert!(Arc::ptr_eq(&self.schema, &chunk.chunk_schema_ref()));
        assert_eq!(chunk.columns().len(), self.arrays.len());
        for (actual, original) in chunk.columns().iter().zip(&self.arrays) {
            assert!(
                Arc::ptr_eq(actual, &original.upgrade().unwrap()),
                "the carrier was reconstructed"
            );
        }
        assert_eq!(
            chunk.columns()[0].data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert!(self.received.lock().unwrap().replace(chunk).is_none());
        Ok(())
    }
    fn advance(&mut self) -> ExecutionResult<RootWriterStep> {
        Ok(if self.finished {
            RootWriterStep::Complete
        } else {
            RootWriterStep::InputDone
        })
    }
    fn finish(&mut self) {
        self.finished = true;
    }
    fn stop(&mut self) {}
    fn writable(&self) -> Arc<Observable> {
        Arc::new(Observable::new())
    }
}

fn json_documents() -> LargeBinaryArray {
    use novarocks_functions::{
        KernelFailure,
        json_value::{JsonWork, parse},
    };
    struct Work;
    impl JsonWork for Work {
        type Reservation = ();
        fn step(&mut self) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn reserve(&mut self, _: usize) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
            Ok(())
        }
    }
    LargeBinaryArray::from_iter_values(
        ["{}", r#"{"x":1}"#, "[]"]
            .into_iter()
            .map(|text| parse(text, &mut Work).unwrap()),
    )
}

fn source_chunk() -> Chunk {
    let dictionary: ArrayRef = Arc::new(
        [Some("alpha"), None, Some("omega")]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>(),
    );
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(7), None]),
        None,
        Some(vec![Some(11)]),
    ]));
    let json_field = field_with_logical_type(
        Field::new("document", DataType::LargeBinary, false).with_metadata(HashMap::from([(
            "nested_origin".to_string(),
            "catalog-json-field".to_string(),
        )])),
        LogicalType::Json,
    );
    let nested_fields = Fields::from(vec![
        Field::new("items", list.data_type().clone(), true),
        json_field,
    ]);
    let nested: ArrayRef = Arc::new(
        StructArray::try_new(nested_fields, vec![list, Arc::new(json_documents())], None).unwrap(),
    );
    let arrays = vec![dictionary, nested];
    let fields = [
        Field::new("encoded", arrays[0].data_type().clone(), true).with_metadata(HashMap::from([
            ("carrier_origin".to_string(), "original".to_string()),
        ])),
        Field::new("nested", arrays[1].data_type().clone(), false).with_metadata(HashMap::from([
            ("nested_contract".to_string(), "preserved".to_string()),
        ])),
    ];
    let slots = fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, field)| {
            ChunkSlotSchema::new_with_field(
                SlotId::new(ordinal as u32 + 1),
                field,
                None,
                Some(ordinal as i32 + 101),
            )
        })
        .collect();
    let schema = Arc::new(
        ChunkSchema::try_new_with_schema_metadata(
            slots,
            HashMap::from([("source_owner".to_string(), "original-fixture".to_string())]),
        )
        .unwrap(),
    );
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), arrays).unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}

fn run_driver(chunk: Chunk, sink: Box<dyn Operator>) -> OperatorProfiles {
    let profiler = Profiler::new("root-original-carrier");
    let profiles = vec![
        OperatorProfiles::new(profiler.child("Source")),
        OperatorProfiles::new(profiler.child("Receiver")),
    ];
    let sink_profile = profiles[1].clone();
    let runtime = Arc::new(RuntimeState::for_local_execution(
        None, None, None, None, None,
    ));
    let mut driver = Driver::new(
        0,
        vec![
            Box::new(Source::new(OneChunkSource { chunk: Some(chunk) })),
            sink,
        ],
        Some(profiler),
        profiles,
        runtime,
        None,
    );
    for _ in 0..16 {
        match driver.process(Duration::from_millis(20)) {
            DriverState::Finished => return sink_profile,
            DriverState::Ready | DriverState::Running => {}
            DriverState::Failed(error) => panic!("driver failed: {error}"),
            other => panic!("driver did not finish its finite input: {other:?}"),
        }
    }
    panic!("driver failed to finish within the bounded turn count")
}

#[test]
fn the_root_writer_receives_the_original_carrier_and_schema() {
    let chunk = source_chunk();
    let arrays = chunk
        .columns()
        .iter()
        .map(Arc::downgrade)
        .collect::<Vec<_>>();
    let schema = chunk.chunk_schema_ref();
    let original = arrays[0].clone();
    let received = Arc::new(Mutex::new(None));
    let writer = KeepingWriter {
        received: Arc::clone(&received),
        arrays,
        schema: Arc::clone(&schema),
        finished: false,
    };
    let factory = RootResultSinkOperatorFactory::try_new(Box::new(writer), 1).unwrap();
    factory.bind_pipeline_dop(1).unwrap();
    let profiles = run_driver(chunk, factory.create(1, 0));
    let chunk = received.lock().unwrap().take().unwrap();
    assert!(Arc::ptr_eq(&schema, &chunk.chunk_schema_ref()));
    assert_eq!(profiles.unique.counter_value("DictInputColumns"), Some(0));
    assert_eq!(
        profiles.unique.counter_value("DictHydratedColumns"),
        Some(0)
    );
    assert_eq!(
        profiles.common.counter_value("OperatorPeakMemoryUsage"),
        Some(0)
    );
    assert!(original.upgrade().is_some());
    drop(chunk);
    assert!(original.upgrade().is_none());
}

#[test]
fn an_ordinary_receiver_hydrates_dictionaries_and_records_its_profile() {
    use novarocks_scalar_types::{
        FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    // The Root writer fixture above intentionally retains imported
    // metadata. This ordinary receiver has an explicit complete declaration,
    // including nested JSON; execution metadata cannot author that domain.
    let source = source_chunk();
    let storage = ValueTypeStorageLifetime::pure();
    let item =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), true, storage.clone()).unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(item), true, storage.clone()).unwrap();
    let json = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        false,
        storage.clone(),
    )
    .unwrap();
    let semantic = ValueTypeRef::try_new(
        ValueKind::Struct(
            vec![
                ValueField::new("items", list, storage.clone()),
                ValueField::new("document", json, storage.clone()),
            ]
            .into_boxed_slice(),
        ),
        false,
        storage.clone(),
    )
    .unwrap();
    let nested_layout = DataType::Struct(Fields::from(vec![
        Field::new(
            "items",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        ),
        Field::new("document", DataType::LargeBinary, false),
    ]));
    let declarations = [
        FunctionValueType::new(DataType::Utf8, true),
        FunctionValueType::try_from_value(
            semantic,
            ValueLayout::try_new(&nested_layout, storage.clone()).unwrap(),
        )
        .unwrap(),
    ];
    let slots = source
        .chunk_schema()
        .slots()
        .iter()
        .zip(&declarations)
        .map(|(source, declaration)| {
            ChunkSlotSchema::try_new_typed(
                source.slot_id(),
                Arc::new(source.field().clone()),
                declaration.typed_binding().clone(),
                source.unique_id(),
                storage.clone(),
            )
            .unwrap()
        })
        .collect();
    let schema = Arc::new(ChunkSchema::try_new_typed(slots, storage).unwrap());
    let factory = novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("ordinary receiver typed source"),
        Arc::new(novarocks_execution::runtime::runtime_state::RuntimeErrorState::default()),
    ).unwrap();
    let owner = factory.begin_typed_construction(&schema).unwrap();
    let chunk = Chunk::try_new_typed_with_columns_owned_observed::<
        novarocks_execution::exec::pipeline::operator::ConstructionFailure,
        _,
    >(
        schema,
        source.columns().to_vec(),
        source.len(),
        owner.storage_lifetime(),
        |step| owner.observe(0, &[], step),
    )
    .unwrap();
    drop(source);
    let original_array = Arc::clone(&chunk.columns()[0]);
    let metadata = chunk.schema().metadata().clone();
    let received = Arc::new(Mutex::new(None));
    let sink = OrdinaryReceiver {
        received: Arc::clone(&received),
    };
    let mut receiver = Transform::hydrating(sink);
    receiver.set_construction_factory(factory);
    let profiles = run_driver(chunk, Box::new(receiver));
    let chunk = received.lock().unwrap().take().unwrap();
    assert!(!Arc::ptr_eq(&original_array, &chunk.columns()[0]));
    assert_eq!(chunk.schema().metadata(), &metadata);
    assert!(metadata.is_empty());
    assert!(matches!(
        chunk.chunk_schema().slots()[1]
            .typed_binding()
            .value_type()
            .child_type_at(1)
            .unwrap()
            .kind(),
        ValueKind::Nominal(ValueLogicalType::Json),
    ));
    let values = chunk.columns()[0]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(values.value(0), "alpha");
    assert!(values.is_null(1));
    assert_eq!(values.value(2), "omega");
    assert_eq!(profiles.unique.counter_value("DictInputColumns"), Some(1));
    assert_eq!(
        profiles.unique.counter_value("DictHydratedColumns"),
        Some(1)
    );
    assert_eq!(profiles.unique.counter_value("DictHydratedRows"), Some(3));
}
