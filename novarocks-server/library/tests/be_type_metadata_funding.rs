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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0218."
)]

//! Real Server GLOBAL, production Type host and original source-field producer.
//! This target is isolated and run with --test-threads=1. It proves the bounded
//! birth/last-free protocol; production query retirement and MEM cost stay open.

use arrow::array::{ArrayRef, Int64Array, StructArray};
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_memory::lane::{RecordRef, global_store};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use novarocks_native_adapter::worker_task_execution::node_test_support::{
    PreparationStop, RpcNodePreparation,
};
use novarocks_native_adapter::worker_task_execution::{
    TypeMaterializationJournal, TypeMaterializationRefusal, materialize_package_types_for_test,
};
use novarocks_plan_codec::host_projection_v2::ProjectionFailure;
use novarocks_plan_codec::physical_package_v2::test_support::types_projection_limits;
use novarocks_proto::{physical_package_v2 as package, physical_type_v2 as wire, plan};
use novarocks_type_contract::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_types::{
    QueryId,
    identity::{AttemptId, QueryExecutionId},
};
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn binding(limit: u64) -> QueryMemoryBinding {
    let process_bytes = 64 << 20;
    let manager = LocalMemoryManager::for_worker(process_bytes, process_bytes / 4, limit).unwrap();
    let query_id = QueryId::new(37, 1);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let query = manager.open_query(ExternalRef::new(37, 1), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    QueryMemoryBinding::for_worker_scope(execution, &manager, scope).unwrap()
}
fn source() -> package::FragmentPackage {
    use novarocks_proto::value_type as logical;
    let metadata = (0..32)
        .map(|n| plan::ArrowFieldMetadataEntry {
            key: format!("{n:02}{}", "k".repeat(1000)),
            value: "v".repeat(4096),
        })
        .collect();
    package::FragmentPackage {
        types: Some(wire::TypeTable {
            carriers: vec![wire::CarrierTypeDefinition {
                id: 0,
                kind: Some(wire::carrier_type_definition::Kind::Primitive(
                    plan::ArrowPrimitiveType::Int64 as i32,
                )),
            }],
            value_types: vec![wire::ValueTypeDefinition {
                id: 0,
                carrier_type_id: Some(0),
                logical_type_id: Some(0),
            }],
            logical_types: vec![logical::LogicalTypeDefinition {
                id: Some(0),
                nullable: false,
                kind: Some(logical::logical_type_definition::Kind::Scalar(
                    logical::ScalarValue {
                        kind: logical::ScalarKind::Int64 as i32,
                        ..Default::default()
                    },
                )),
            }],
            ..Default::default()
        }),
        source_fields: Some(wire::SourceFieldTable {
            shape: Some(wire::TypeTable {
                carriers: vec![wire::CarrierTypeDefinition {
                    id: 1,
                    kind: Some(wire::carrier_type_definition::Kind::Primitive(
                        plan::ArrowPrimitiveType::Int64 as i32,
                    )),
                }],
                fields: vec![wire::FieldDefinition {
                    id: 2,
                    name: "f".repeat(1024),
                    nullable: false,
                    carrier_type_id: Some(1),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            field_facts: vec![wire::SourceArrowFieldFacts {
                field_id: Some(2),
                metadata,
                ..Default::default()
            }],
        }),
        writes: vec![package::FrozenWriterRecipe {
            input: Some(package::ConnectorWriteInputShape {
                kind: Some(package::connector_write_input_shape::Kind::Data(
                    package::ConnectorWriteDataInput {
                        fields: vec![package::ConnectorWriteFieldBinding {
                            storage_value_type_id: None,
                            source_field_id: Some(2),
                            field_token: vec![],
                            value_type_id: Some(0),
                        }],
                    },
                )),
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}
// Explicit fixture source ceiling, including DTO vectors, strings and headers.
// This invoice is only a numerical floor; it is excluded from the fresh grant.
const SOURCE_INVOICE: usize = 1 << 20;
fn token(value: &String) -> RecordRef {
    assert!(value.capacity() >= 512);
    // SAFETY: this target links Server's GLOBAL. The live Rust String has an
    // initialized eight-byte tag immediately after its original capacity.
    unsafe { RecordRef::read_allocation_owner(value.as_ptr().add(value.capacity())) }
}

#[test]
fn original_large_field_alias_keeps_real_origin_to_cross_thread_last_free() {
    // Reference the Server library, which installs the only GLOBAL wrapper.
    let _ = novarocks_server_application::memory_observation::snapshot();
    let binding = binding(16 << 20);
    let source = source();
    let source_token = token(
        &source
            .source_fields
            .as_ref()
            .unwrap()
            .shape
            .as_ref()
            .unwrap()
            .fields[0]
            .name,
    );
    let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
    let mut journal = TypeMaterializationJournal::default();
    let table = binding
        .run_attributed(|| {
            materialize_package_types_for_test(
                &source,
                SOURCE_INVOICE,
                types_projection_limits(),
                &Control,
                &owner.loan(),
                &mut journal,
            )
        })
        .unwrap()
        .unwrap();
    binding.check_publication().unwrap();
    assert!(journal.facts.is_some());
    let field = Arc::clone(table.source_field(2).unwrap());
    let reference = token(field.name());
    assert_ne!(reference, source_token);
    assert_eq!(
        token(
            &source
                .source_fields
                .as_ref()
                .unwrap()
                .shape
                .as_ref()
                .unwrap()
                .fields[0]
                .name
        ),
        source_token,
        "old source was never retagged"
    );
    for (key, value) in field.metadata() {
        assert_eq!(token(key), reference);
        assert_eq!(token(value), reference);
    }
    let before = global_store().snapshot_ref(reference).unwrap();
    assert_eq!(reference, binding.memory_scope().unwrap().record_ref());
    assert!(before.outstanding > 64);
    let array = StructArray::new(
        vec![Arc::clone(&field)].into(),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        None,
    );
    let alias = Arc::clone(&field);
    drop(table);
    drop(array);
    drop(field);
    drop(source);
    let retained = global_store().snapshot_ref(reference).unwrap();
    assert!(retained.outstanding > 64 && retained.tagged_bytes > 0);
    let query = binding.memory_scope().unwrap().query().clone();
    let retained_bytes = query.accounted_bytes();
    assert!(retained_bytes > 0);
    assert_eq!(query.pool().residual_bytes(), 0);
    drop(binding);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().residual_bytes(), retained_bytes);
    let worker = std::thread::spawn(move || drop(alias));
    worker.join().unwrap();
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
    assert!(
        global_store()
            .snapshot_ref(reference)
            .is_none_or(|record| record.outstanding == 0 && record.tagged_bytes == 0)
    );
}

#[test]
fn materialized_type_metadata_hits_original_task_limit_before_publication() {
    let _ = novarocks_server_application::memory_observation::snapshot();
    let source = source();
    let binding = binding(16 << 10);
    let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
    let mut journal = TypeMaterializationJournal::default();
    let table = binding
        .run_attributed(|| {
            materialize_package_types_for_test(
                &source,
                SOURCE_INVOICE,
                types_projection_limits(),
                &Control,
                &owner.loan(),
                &mut journal,
            )
        })
        .unwrap()
        .unwrap();
    // The original type host produced real retained field metadata in the
    // original Task scope. The native receiver uses this publication check after
    // preparing the complete package and dormant execution.
    use novarocks_execution_contract::failure::FailureProjection;
    let scope = binding.memory_scope().unwrap();
    assert!(scope.query().accounted_bytes() > scope.query().limit_bytes() as i64);
    let exceeded = scope.check_limit().unwrap_err();
    let before = binding.check_publication().unwrap_err();
    let facts = before.failure_fact().resource().unwrap();
    assert_eq!(facts.limit, Some(exceeded.limit_bytes));
    assert_eq!(
        facts.committed,
        u64::try_from(exceeded.allocated_bytes).ok()
    );
    assert_eq!(facts.requested, Some(exceeded.delta_bytes));
    assert!(journal.facts.is_some());
    drop(table);
    assert_eq!(binding.memory_scope().unwrap().query().accounted_bytes(), 0);
}

#[test]
fn original_type_host_preserves_original_worker_stop() {
    let _ = novarocks_server_application::memory_observation::snapshot();
    let source = source();
    let binding = binding(16 << 20);
    let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
    assert!(owner.stop(PreparationStop::Abort(
        novarocks_execution_contract::AbortCause::QueryFailed
    )));
    let loan = owner.loan();
    let accepted = loan.checkpoint().unwrap_err();
    let mut journal = TypeMaterializationJournal::default();
    let error = materialize_package_types_for_test(
        &source,
        SOURCE_INVOICE,
        types_projection_limits(),
        &Control,
        &loan,
        &mut journal,
    )
    .err()
    .unwrap();
    let ProjectionFailure::Host(TypeMaterializationRefusal::Interrupted(original)) = error else {
        panic!("expected original Worker interruption: {error:?}");
    };
    assert!(std::ptr::eq(original.cause(), accepted.cause()));
    assert_eq!(binding.memory_scope().unwrap().query().accounted_bytes(), 0);
}

fn preparation_identity(
    execution: novarocks_types::identity::QueryExecutionId,
) -> novarocks_execution_contract::TaskIdentity {
    use novarocks_types::identity::{StageId, TaskId, WorkerProcessId};
    novarocks_execution_contract::TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        WorkerProcessId::new_v7(),
    )
}
