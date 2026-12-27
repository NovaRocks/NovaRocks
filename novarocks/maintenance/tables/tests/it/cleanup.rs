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

use novarocks_table_maintenance::product::{
    DistributedRewriteSession, MaintenanceFuture, RewriteIntent, TableMaintenanceEffectPort,
    TableMaintenanceProduct,
};
use novarocks_table_maintenance::runtime::TerminalError;
use novarocks_table_maintenance::{
    MaintenanceActionOutcome, MaintenanceActionRequest, MaintenanceTarget,
};

fn target() -> MaintenanceTarget {
    MaintenanceTarget {
        catalog: "catalog".to_string(),
        namespace: "namespace".to_string(),
        table: "table".to_string(),
    }
}

struct CleanupPort {
    calls: std::sync::atomic::AtomicUsize,
    terminal: Result<MaintenanceActionOutcome, TerminalError>,
}

impl TableMaintenanceEffectPort for CleanupPort {
    fn reject_user_action_on_mv<'a>(
        &'a self,
        _: &'a MaintenanceTarget,
    ) -> MaintenanceFuture<'a, Result<(), TerminalError>> {
        Box::pin(async { Ok(()) })
    }

    fn execute_metadata(
        &self,
        _: MaintenanceActionRequest,
    ) -> MaintenanceFuture<'_, Result<MaintenanceActionOutcome, TerminalError>> {
        unreachable!("cleanup never executes metadata")
    }

    fn begin_rewrite<'a>(
        &'a self,
        _: &'a MaintenanceTarget,
        _: RewriteIntent,
    ) -> MaintenanceFuture<'a, Result<Box<dyn DistributedRewriteSession + 'a>, String>> {
        unreachable!("cleanup never starts rewrite")
    }

    fn execute_cleanup<'a>(
        &'a self,
        _: &'a MaintenanceTarget,
        _: i64,
    ) -> MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { self.terminal.clone() })
    }
}

#[tokio::test]
async fn cleanup_preserves_the_governed_terminal() {
    use novarocks_coordination_types::ExecutionEffect;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let product = TableMaintenanceProduct::default();
    let terminal = TerminalError::known_uncommitted("original cleanup refusal")
        .with_effect(ExecutionEffect::External);
    let effects = CleanupPort {
        calls: AtomicUsize::new(0),
        terminal: Err(terminal),
    };
    let request = MaintenanceActionRequest::RemoveOrphanFiles {
        target: target(),
        older_than_ms: 1,
    };
    let error = product
        .execute_user_action(&effects, request)
        .await
        .unwrap_err();
    assert_eq!(error.message, "original cleanup refusal");
    assert_eq!(error.effect, Some(ExecutionEffect::External));
    assert_eq!(effects.calls.load(Ordering::SeqCst), 1);
}
