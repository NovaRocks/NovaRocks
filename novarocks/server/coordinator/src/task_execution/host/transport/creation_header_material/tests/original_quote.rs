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

//! The original creation header quote includes every original codec-owned field.
//! This is a material/quote component; it grants no Backend work or exit proof.

use super::*;
use novarocks_execution_types::OperationEnvelope;
use novarocks_proto::novarocks::{QueryOptions, RuntimeFilterContribution};
use novarocks_rpc_codec::domain::stored_message;
use std::time::Duration;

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
    let mut preparation = CreationHeaderMaterialPreparation::new();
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
    let wire = crate::rpc::task_transport::wire::encode_header(&request).unwrap();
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
