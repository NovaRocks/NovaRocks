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

//! Retain both frozen and interrupted original header material.

use super::*;
use novarocks_attempt::effect::OperationIntent;
use novarocks_coordination::header::{
    NodeExecutionCreationHeaderFacts, NodeExecutionCreationHeaderSource,
};
use novarocks_execution_types::ContentFingerprint;
use novarocks_proto::novarocks::{QueryOptions, RuntimeFilterContribution};
use novarocks_rpc_codec::{domain::stored_message, operation::wire_size};

use crate::{
    query_execution::lifecycle_plan::QueryCredentialLeases,
    task_execution::sources::AttemptCreationHeaderFacts,
};
use novarocks_execution_types::CodecOwnedContent;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::sync::{
    Mutex, Weak,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Clone, Copy, Debug)]
enum InterruptedGetter {
    Size,
    Fingerprint,
}

#[derive(Debug)]
struct OriginalContent {
    content: Arc<dyn CodecOwnedContent>,
    interruption: Option<InterruptedGetter>,
    cause: Arc<String>,
    drops: Arc<AtomicUsize>,
}
impl Drop for OriginalContent {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl CodecOwnedContent for OriginalContent {
    fn fingerprint(&self) -> ContentFingerprint {
        if matches!(self.interruption, Some(InterruptedGetter::Fingerprint)) {
            std::panic::panic_any(self.cause.clone());
        }
        self.content.fingerprint()
    }
    fn encoded_len(&self) -> usize {
        if matches!(self.interruption, Some(InterruptedGetter::Size)) {
            std::panic::panic_any(self.cause.clone());
        }
        self.content.encoded_len()
    }
    fn stored_representation(&self) -> Option<&(dyn std::any::Any + 'static)> {
        // The new codec reads the original stored representation. Preserve
        // both interruptions while obtaining this borrowed carrier.
        let _ = self.encoded_len();
        let _ = self.fingerprint();
        self.content.stored_representation()
    }
}
struct OriginalFacts<'a> {
    original: &'a AttemptCreationHeaderFacts,
    interruption: InterruptedGetter,
    calls: AtomicUsize,
    cause: Arc<String>,
    drops: Arc<AtomicUsize>,
    returned: Mutex<Vec<Weak<OriginalContent>>>,
}
impl NodeExecutionCreationHeaderSource for OriginalFacts<'_> {
    fn facts_for(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<NodeExecutionCreationHeaderFacts, novarocks_coordination::creation::GraphError>
    {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let mut facts = self.original.facts_for(node_execution)?;
        let content = Arc::new(OriginalContent {
            content: facts.catalog_binding,
            interruption: (call == 1).then_some(self.interruption),
            cause: self.cause.clone(),
            drops: self.drops.clone(),
        });
        self.returned.lock().unwrap().push(Arc::downgrade(&content));
        facts.catalog_binding = content;
        Ok(facts)
    }
}

#[test]
fn interrupted_creation_header_getter_retains_same_pending_and_completed_facts_without_reinvocation()
 {
    for interruption in [InterruptedGetter::Size, InterruptedGetter::Fingerprint] {
        let execution =
            QueryExecutionId::new(QueryId::new(0xa9, 0xb3), AttemptId::new(1).unwrap()).unwrap();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let node_execution_refs = [
            novarocks_cluster_types::testkit::worker_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ]
        .map(|backend| NodeExecutionRef::new(execution, coordinator, backend));
        let original = AttemptCreationHeaderFacts::freeze(
            Default::default(),
            node_execution_refs.map(|p| (p.worker_process_id(), Default::default())),
            Default::default(),
            &QueryCredentialLeases::empty(),
        )
        .unwrap();
        let cause = Arc::new("original opaque getter panic".to_owned());
        let drops = Arc::new(AtomicUsize::new(0));
        let source = OriginalFacts {
            original: &original,
            interruption,
            calls: AtomicUsize::new(0),
            cause: cause.clone(),
            drops: drops.clone(),
            returned: Mutex::new(Vec::new()),
        };
        let mut preparation = CreationHeaderMaterialPreparation::new(
            novarocks_coordinator_rpc::pricing::price_header,
        );
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            preparation.freeze(
                &source,
                node_execution_refs,
                MaxWait::default_for(OperationKind::CreationHeader),
            )
        }))
        .unwrap_err();
        assert!(Arc::ptr_eq(
            panic.downcast_ref::<Arc<String>>().unwrap(),
            &cause
        ));
        let originals = source.returned.lock().unwrap();
        assert_eq!(originals.len(), 2);
        assert!(originals[1].upgrade().is_some());
        assert!(originals[0].upgrade().is_some());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(
            preparation
                .freeze(
                    &source,
                    node_execution_refs,
                    MaxWait::default_for(OperationKind::CreationHeader)
                )
                .is_err()
        );
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
        let mut next = NonZeroU64::new(37).unwrap();
        assert!(preparation.take_material(&mut next).is_err());
        assert_eq!(next.get(), 37);
        drop(preparation);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        assert!(
            originals
                .iter()
                .all(|original| original.upgrade().is_none())
        );
    }
}
#[test]
fn original_creation_header_quote_counts_nonempty_query_options_and_all_original_fields() {
    let graph = crate::task_execution::tests::unstarted_chain_graph();
    let root = graph.root_identity();
    let node_execution = graph.task(root.task_id()).unwrap().node_execution();
    let source = AttemptCreationHeaderFacts::freeze(
        Default::default(),
        [(
            node_execution.worker_process_id(),
            RuntimeFilterContribution {
                participant_id: 37,
                ..Default::default()
            },
        )],
        QueryOptions {
            query_memory_limit_per_node_bytes: Some(4096),
            pipeline_dop: 3,
            ..Default::default()
        },
        &QueryCredentialLeases::empty(),
    )
    .unwrap();
    let original = source.facts_for(node_execution).unwrap();
    let option_bytes = original.query_options.encoded_len();
    assert!(
        option_bytes > 0,
        "the original query options have a real encoded body"
    );
    let wait = MaxWait::default_for(OperationKind::CreationHeader);
    let mut preparation =
        CreationHeaderMaterialPreparation::new(novarocks_coordinator_rpc::pricing::price_header);
    preparation.freeze(&source, [node_execution], wait).unwrap();
    let mut next = NonZeroU64::new(17).unwrap();
    let (quotes, material) = preparation.take_material(&mut next).unwrap();
    assert_eq!(quotes.len(), 1);
    assert_eq!(next.get(), 18);
    let quote = quotes[&node_execution];
    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let intent = OperationIntent::CreationHeader {
        envelope: OperationEnvelope::with_default_wait(operation_id, OperationKind::CreationHeader),
        node_execution,
        material: quote.material,
    };
    let request = material.resolve(&intent).unwrap();
    assert_eq!(request.identity(), &original.identity);
    let replay = material.resolve(&intent).unwrap();
    assert!(Arc::ptr_eq(&replay, &request));
    assert_eq!(request.envelope(), intent.envelope());
    assert_eq!(request.node_execution(), node_execution);
    assert!(Arc::ptr_eq(
        request.catalog_binding(),
        &original.catalog_binding
    ));
    assert!(Arc::ptr_eq(
        request.initial_runtime_filter(),
        &original.initial_runtime_filter
    ));
    assert!(Arc::ptr_eq(
        request.query_options(),
        &original.query_options
    ));
    assert!(Arc::ptr_eq(
        request.initial_credential().material(),
        original.initial_credential.material()
    ));
    let decoded = stored_message::<QueryOptions>(request.query_options().as_ref()).unwrap();
    assert_eq!(decoded.query_memory_limit_per_node_bytes, Some(4096));
    assert_eq!(decoded.pipeline_dop, 3);
    let wire = novarocks_coordinator_rpc::wire::encode_header(&request).unwrap();
    let mut expected = Vec::new();
    prost::encoding::message::encode(3, &wire, &mut expected);
    assert_eq!(quote.size.request, expected.len());
    assert_eq!(
        quote.size.reply,
        wire_size::creation_header_reply_bound().unwrap()
    );
    let short = MaxWait::new(Duration::from_millis(1)).unwrap();
    let retry = material
        .resolve(&intent.clone().with_max_wait(short))
        .unwrap();
    assert_eq!(retry.envelope().operation_id(), operation_id);
    assert_eq!(retry.envelope().max_wait(), short);
    assert!(Arc::ptr_eq(request.query_options(), retry.query_options()));
    for (target, operation, reference) in [
        (
            NodeExecutionRef::new(
                node_execution.query_execution_id(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            operation_id,
            quote.material,
        ),
        (
            node_execution,
            novarocks_execution_types::testkit::task_operation_id(),
            quote.material,
        ),
        (node_execution, operation_id, PayloadRef(next)),
    ] {
        let foreign = OperationIntent::CreationHeader {
            envelope: OperationEnvelope::with_default_wait(
                operation,
                OperationKind::CreationHeader,
            ),
            node_execution: target,
            material: reference,
        };
        assert!(material.resolve(&foreign).is_err());
    }
    assert!(Arc::ptr_eq(&request, &material.resolve(&intent).unwrap()));
}

#[test]
fn original_creation_and_response_limits_precede_freezing_the_input() {
    use crate::task_execution::{
        creation::tests::deployment_freezes_on_this_thread, tests::unstarted_chain_graph,
    };
    use novarocks_attempt::{
        error::{CapacityBound, TaskExecutionError},
        failure::AttemptFailure,
    };
    let before = deployment_freezes_on_this_thread();
    let mut start = start();
    let mut next = NonZeroU64::new(10).unwrap();
    let (graph, creations) = unstarted_chain_graph()
        .into_attempt_graph(
            &mut next,
            start.plan.wait_caps.for_kind(OperationKind::CreateTask),
        )
        .unwrap();
    assert_eq!(graph.tasks.len(), creations.len());

    let original = *start.plan.headers.values().next().unwrap();
    let node_execution = graph.tasks[&graph.root.task_id()].node_execution;
    start.activation.identity =
        AttemptActivationIdentity::from_parts(92, graph.root.query_execution_id(), 1);
    start.plan.headers = [(node_execution, original)].into();
    start.plan.graph = graph;
    let transport = &mut start.plan.transport;
    let request = start
        .plan
        .graph
        .tasks
        .values()
        .map(|task| task.creation.size.request)
        .max()
        .unwrap()
        .max(original.size.request)
        + transport.ordinary_response_limit_field_bytes;
    let reply = start
        .plan
        .graph
        .tasks
        .values()
        .map(|task| task.creation.size.reply)
        .max()
        .unwrap()
        .max(original.size.reply);
    transport.ordinary_request_max_bytes = request;
    transport.ordinary_response_max_bytes = reply;
    let first_dispatch = |start| boot(start).1;
    for (actual, is_reply) in [(request, false), (reply, true)] {
        let mut invalid = super::start();
        invalid.activation.identity = start.activation.identity;
        invalid.plan = start.plan.clone();
        if is_reply {
            invalid.plan.transport.ordinary_response_max_bytes -= 1;
        } else {
            invalid.plan.transport.ordinary_request_max_bytes -= 1;
        }
        let refused = first_dispatch(invalid);
        assert!(refused.stop_producing);
        assert!(
            !refused
                .effects
                .iter()
                .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
        );
        let Some(Err(AttemptFailure::TaskProtocol(failure))) = refused.round_result else {
            panic!("the indivisible original method must fail before dispatch")
        };
        assert_eq!(
            *failure,
            TaskExecutionError::Capacity(CapacityBound::OperationBytes {
                actual,
                limit: actual - 1
            })
        );
    }
    let accepted = first_dispatch(start);
    assert!(
        accepted
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    assert_eq!(before, deployment_freezes_on_this_thread());
    drop(creations);
}
