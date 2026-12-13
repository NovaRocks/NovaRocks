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
use std::future::pending;

#[path = "../service_tests.rs"]
mod operations;

#[tokio::test]
async fn stopping_product_service_rejects_new_foreground_activity() {
    let service = MvKeyedProductService::default();
    service.begin_stopping();
    let target = MvTarget::from_parts(Some("ice"), "sales", "mv_orders");
    assert!(matches!(
        service.acquire_foreground_async(target, pending()).await,
        Err(MvActivityAdmissionError::Stopping)
    ));
}

#[tokio::test]
async fn original_operations_and_service_share_the_same_fifo() {
    let service = MvKeyedProductService::default();
    let original = service.original_operations();
    assert!(Arc::ptr_eq(&original, &service.original_operations()));
    let target = MvTarget::from_parts(Some("ice"), "db", "mv");
    let held = original
        .acquire_foreground_async(target.clone(), pending())
        .await
        .unwrap();
    let mut waiting = Box::pin(service.acquire_foreground_async(target.clone(), pending()));
    assert!(futures::poll!(&mut waiting).is_pending());
    let mut later = Box::pin(original.acquire_foreground_async(target, pending()));
    assert!(futures::poll!(&mut later).is_pending());
    drop(held);
    assert!(futures::poll!(&mut later).is_pending());
    let handed = waiting.await.unwrap();
    assert!(futures::poll!(&mut later).is_pending());
    drop(handed);
    drop(later.await.unwrap());
}

mod original_failure_tests {
    use super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn committed_finalization_keeps_original_source_without_reclassifying_its_fact() {
        let source =
            SharedFailureCause::new(novarocks_scalar_types::CompileControlError::Cancelled);
        let fact = source.failure_fact();
        let error = known_committed_finalize_failure(
            MvProviderFailure::new(
                crate::ports::MvProviderFailureKind::Unavailable,
                "original refusal",
            )
            .with_original_failure(source.clone()),
        );
        assert_eq!(
            error.kind(),
            MvProductErrorKind::KnownCommittedFinalizeFailed
        );
        assert_eq!(error.original_failure(), Some(&source));
        assert_eq!(error.original_failure().unwrap().failure_fact(), fact);
        assert_eq!(error.compile_control_error(), None);
        assert_eq!(
            std::error::Error::source(&error)
                .and_then(|cause| cause.downcast_ref::<SharedFailureCause>()),
            Some(&source),
        );
    }
}
