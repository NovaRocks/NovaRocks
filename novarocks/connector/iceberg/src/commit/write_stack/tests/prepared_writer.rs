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

use super::*;
use crate::commit::write_stack::{execution::IcebergWriteStackExecution, test_support};
use novarocks_connector_api::connector::write_stack::{
    ConnectorOpenWriterRequest, ConnectorWriteAbortProduction, ConnectorWriteExecution,
    ConnectorWriteFinishPublication, ConnectorWriteFinishRequestRef, ConnectorWriteProductionProof,
    ConnectorWriterPhysicalContext,
};

struct Drivers(WriteTargetOrdinal, [ConnectorWriterPhysicalContext; 2]);
impl ConnectorWriteProductionProof for Drivers {
    fn admits(
        &self,
        target: WriteTargetOrdinal,
        physical: &ConnectorWriterPhysicalContext,
    ) -> Result<bool, ConnectorError> {
        Ok(self.0 == target && self.1.contains(physical))
    }
}

#[test]
fn drivers_share_the_projection_and_commit_independent_files() {
    let lake = FrozenRewriteLake::new();
    let session = lake
        .executor
        .block_on(
            lake.control
                .begin_write_async(ordinary_async_test_begin(request_context())),
        )
        .unwrap();
    let target = &session.targets()[0];
    let schema = Arc::new(Schema::new(
        target
            .input()
            .fields_iter()
            .map(|f| f.field().clone())
            .collect::<Vec<_>>(),
    ));
    let execution = IcebergWriteStackExecution::new(
        session.commit_session().binding().catalog_handle().clone(),
        lake.adapter.clone(),
        lake.runtime.resources().planning_binding().clone(),
    );
    let physical =
        [0, 1].map(|driver| ConnectorWriterPhysicalContext::new([1; 16], 1, [2; 16], driver, 0));
    let query = write_query_identity();
    let commit = session.commit_session();
    let ordinal = target.ordinal();
    lake.control
        .begin_write_query(
            commit,
            &query,
            &[ordinal],
            Some(Arc::new(Drivers(ordinal, physical))),
            None,
        )
        .unwrap();
    let prepared = execution
        .prepare_writer(target.handle().clone(), ordinal, &schema)
        .unwrap();
    let metadata = {
        let crate::commit::write_stack::execution::PreparedIcebergWriter::Data(state) =
            lake.adapter.prepared_writer(&prepared).unwrap()
        else {
            panic!("data branch")
        };
        Arc::downgrade(&state.metadata)
    };
    let [mut first, mut second] = physical.map(|physical| {
        lake.executor
            .block_on(execution.open_writer(ConnectorOpenWriterRequest {
                physical_written_bytes: None,
                resources: Some(test_support::writer_resources()),
                prepared: prepared.clone(),
                target: ordinal,
                expected_schema: schema.clone(),
                physical,
                context: request_context(),
            }))
            .unwrap()
    });
    drop(prepared);
    let batch = |id: i64| {
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()
    };
    lake.executor.block_on(first.append(batch(7))).unwrap();
    lake.executor.block_on(second.append(batch(9))).unwrap();
    let mut fragments = lake.executor.block_on(first.finish()).unwrap();
    drop(first);
    assert!(metadata.upgrade().is_some());
    lake.executor.block_on(second.append(batch(11))).unwrap();
    fragments.extend(lake.executor.block_on(second.finish()).unwrap());
    drop(second);
    assert!(metadata.upgrade().is_none());
    assert_eq!(fragments.len(), 2);
    let path = |n: usize| {
        lake.adapter
            .commit_fragment(&fragments[n])
            .unwrap()
            .path()
            .to_owned()
    };
    assert_ne!(path(0), path(1));
    let (fragments, author) = test_support::paid_fragments(&lake.adapter, fragments);
    lake.control
        .arrive_write_fragments(
            commit,
            &query,
            fragments.into_iter().map(|f| (ordinal, f)).collect(),
            &author,
        )
        .unwrap();
    lake.control.confirm_write_received(commit, &query).unwrap();
    let outcome = lake
        .executor
        .block_on(
            lake.control
                .finish_write_async(ConnectorWriteFinishRequestRef {
                    commit,
                    row_count: 3,
                    statistics: &[],
                    publication: &ConnectorWriteFinishPublication::None,
                    context: &request_context(),
                    production: ConnectorWriteAbortProduction::Unproven,
                }),
        )
        .unwrap();
    assert!(
        matches!(
            outcome,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(lake.rows(), vec![7, 9, 11]);
}
