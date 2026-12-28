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

use super::super::{
    SetOpDeclaration, SetOpInputOperatorFactory,
    artifact::LeftPages,
    finalize::FinalizeWorker,
    frame::{SealedInput, SetOpFrame, capture_work},
};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::{
    exec::{
        chunk::{Chunk, ChunkSchemaRef, typed_fixture},
        hash_table::{
            allocation::AggregateAllocator,
            key_index::{BulkMatch, BulkWork, EvaluatedPage, KeyInput, PreparedKeyBatch},
        },
        operators::local_exchange::LocalExchange,
        pipeline::{
            driver_step::{DriverTurn, WorkPages},
            operator::{
                InputConstructionFactory, InputConstructionOwner, Operator,
                input_construction::try_runtime_input_construction_factory,
            },
            operator_factory::OperatorFactory,
        },
        shared_stage::stage_completion::StageParticipants,
    },
    runtime::{runtime_state::RuntimeState, tracked_state_allocator::expression_allocation_host},
};
use arrow::{
    array::ArrayRef,
    datatypes::{Field, Schema},
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use novarocks_local_program::SlotId;
use novarocks_local_program::{ProgramNodeId, SetOpKind};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};
use std::{
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("test does not sleep")
    }
}

pub(super) struct Fixture {
    pub(super) frame: Arc<SetOpFrame>,
    pub(super) handoff: Arc<LocalExchange>,
    pub(super) tracker: Arc<LayoutProbe>,
    owner: Box<dyn InputConstructionOwner>,
    construction: Arc<dyn InputConstructionFactory>,
    declaration: Arc<SetOpDeclaration>,
    schema: ChunkSchemaRef,
    pub(super) runtime: RuntimeState,
}

impl Fixture {
    pub(super) fn new(kind: SetOpKind, ty: &FunctionValueType, lanes: usize) -> Self {
        let tracker = LayoutProbe::new("set operation original creator");
        let runtime = RuntimeState::default();
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            runtime.error_state(),
        )
        .unwrap();
        let layout = typed_fixture::layout(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                ty.data_type().clone(),
                ty.nullable(),
            )])),
            &[SlotId::new(1)],
            std::slice::from_ref(ty),
        );
        let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        let handoff = LocalExchange::new_handoff(3, 2, 1 << 20);
        let declaration = Arc::new(SetOpDeclaration::new(
            ProgramNodeId::new(0),
            layout,
            kind,
            lanes,
            StageParticipants {
                inputs: 2,
                finalizers: NonZeroUsize::new(3).unwrap(),
                probes: 2 * lanes,
                tails: 3,
            },
            handoff.clone(),
        ));
        let work = Self::ports(owner.as_ref(), &tracker);
        let frame = declaration.prepare(&schema, &work).unwrap();
        frame.completion.activate(owner.as_ref()).unwrap();
        Self {
            frame,
            handoff,
            tracker,
            owner,
            construction: factory,
            declaration,
            schema,
            runtime,
        }
    }

    fn ports<'a>(
        owner: &'a dyn InputConstructionOwner,
        tracker: &Arc<LayoutProbe>,
    ) -> BulkWork<'a> {
        BulkWork {
            owner,
            allocator: AggregateAllocator::new(tracker.clone()),
            host: expression_allocation_host(tracker.clone()),
            control: &Control,
        }
    }

    pub(super) fn work(&self) -> BulkWork<'_> {
        Self::ports(self.owner.as_ref(), &self.tracker)
    }

    pub(super) fn input(&self, slot: usize, array: ArrayRef) {
        let work = self.work();
        let ports = capture_work(&work);
        let mut writer = self.frame.domain.begin_capture(&ports).unwrap();
        let readable = ReachableRows::all(array.len())
            .materialize_observed(&mut |_| Ok::<_, KernelFailure>(()), &mut |_| Ok(()))
            .unwrap();
        let occurrences = (0..array.len()).collect::<Vec<_>>();
        let page = writer
            .push_evaluated(
                EvaluatedPage {
                    arrays: std::slice::from_ref(&array),
                    bindings: self.frame.domain.spec().types(),
                    readable: &readable,
                    occurrences: &occurrences,
                },
                &mut ValueConversionContext::default(),
                &ports,
            )
            .unwrap();
        let left = self.declaration.membership.counts_rows().then(|| {
            let rows = array.len();
            let chunk = Chunk::try_new_typed_with_columns_owned_observed::<
                crate::runtime::task::ExecutionFailure,
                _,
            >(
                self.schema.clone(),
                vec![array],
                rows,
                self.owner.storage_lifetime(),
                |_| Ok(()),
            )
            .unwrap();
            let mut left = LeftPages::default();
            left.record(page, chunk, work.owner).unwrap();
            left
        });
        let capture = writer.seal(&ports).unwrap();
        self.frame
            .inputs
            .normal_input(slot, SealedInput { capture, left })
            .unwrap();
    }

    pub(super) fn workers(&self) -> [FinalizeWorker; 3] {
        std::array::from_fn(|_| FinalizeWorker::new(&self.work()))
    }

    pub(super) fn finalize(&self, workers: &mut [FinalizeWorker; 3]) {
        for _ in 0..5000 {
            for worker in workers.iter_mut() {
                worker.step(&self.frame, &mut turn(), &self.work()).unwrap();
            }
            if self.frame.completion.published().unwrap().is_some() {
                return;
            }
        }
        panic!("all workers must reach original publication")
    }

    pub(super) fn probe_operator(&self, lane: usize, offset: usize) -> Box<dyn Operator> {
        self.prepare_input_operator(
            SetOpInputOperatorFactory::probe(
                self.declaration.clone(),
                self.runtime.error_state(),
                lane,
                offset,
                1,
            )
            .create(1, 0),
        )
    }

    pub(super) fn tail_operator(&self) -> Box<dyn Operator> {
        self.prepare_input_operator(
            super::super::SetOpTailOperatorFactory::new(
                self.declaration.clone(),
                self.runtime.error_state(),
            )
            .create(3, 0),
        )
    }

    pub(super) fn finalize_operator(&self, slot: i32) -> Box<dyn Operator> {
        self.prepare_input_operator(
            super::super::SetOpFinalizeOperatorFactory::new(
                self.declaration.clone(),
                self.runtime.error_state(),
            )
            .create(3, slot),
        )
    }

    pub(super) fn build_operator(&self) -> Box<dyn Operator> {
        self.prepare_input_operator(
            SetOpInputOperatorFactory::build(self.declaration.clone(), self.runtime.error_state())
                .create(2, 0),
        )
    }

    fn prepare_input_operator(&self, mut operator: Box<dyn Operator>) -> Box<dyn Operator> {
        operator.set_construction_factory(self.construction.clone());
        operator.prepare().unwrap();
        operator.bind_runtime_state(&self.runtime).unwrap();
        operator.activate(&self.runtime).unwrap();
        operator
    }

    pub(super) fn probe(&self, lane: usize, slot: usize, array: ArrayRef) {
        let published = self.frame.completion.published().unwrap().unwrap();
        let view = &published.artifact.keys.view;
        let spec = view.spec();
        let work = self.work();
        let readable = ReachableRows::all(array.len())
            .materialize_observed(&mut |_| Ok::<_, KernelFailure>(()), &mut |_| Ok(()))
            .unwrap();
        let rows = (0..array.len()).collect::<Vec<_>>();
        let input = KeyInput::new_for_spec(
            spec,
            &[array],
            spec.types(),
            &readable,
            &rows,
            &mut ValueConversionContext::default(),
            work.owner,
            &|| Ok(()),
        )
        .unwrap();
        let prepared =
            PreparedKeyBatch::from_captured(spec, &input, work.allocator.clone(), &|| Ok(()))
                .unwrap();
        let found = view
            .probe(&prepared, None, work.owner, work.control)
            .unwrap();
        for &key in found.matches() {
            match key {
                BulkMatch::Found(key) => published.artifact.mark(lane, key).unwrap(),
                BulkMatch::Miss => {}
                BulkMatch::Unmatchable => panic!("NULL-equal set keys participate"),
            }
        }
        self.frame.completion.normal_after_output(slot).unwrap();
    }
}

pub(super) const TEST_TAIL_ROWS: NonZeroUsize = NonZeroUsize::new(500).unwrap();

pub(super) fn turn() -> DriverTurn {
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(64).unwrap(),
        soft_target_new_column_bytes: 64 * size_of::<u64>() as u64,
    });
    DriverTurn::with_pages(NonZeroU64::MIN, pages)
}
