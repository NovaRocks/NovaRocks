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
use novarocks_execution_types::ContentFingerprint;
mod original_quote;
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
    ) -> Result<NodeExecutionCreationHeaderFacts, TaskExecutionError> {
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
        let mut preparation = CreationHeaderMaterialPreparation::new();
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
        assert_eq!(preparation.rows.len(), 1);
        assert_eq!(
            preparation.pending.as_ref().unwrap().0,
            node_execution_refs[1]
        );
        let originals = source.returned.lock().unwrap();
        let pending = originals[1].upgrade().unwrap();
        let pending_content: Arc<dyn CodecOwnedContent> = pending.clone();
        assert!(Arc::ptr_eq(
            &preparation.pending.as_ref().unwrap().1.catalog_binding,
            &pending_content
        ));
        drop((pending_content, pending));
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
