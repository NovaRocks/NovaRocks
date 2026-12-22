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

//! Preflight each original package, including replays, before any batch item
//! is admitted. Only the winning preparation interprets plan semantics.

use std::sync::Arc;

use novarocks_plan_codec::resource_preflight_v2::{
    DecodeProjectionLimits, FragmentDecodeResourceModel, ResourceModelError,
};
use novarocks_rpc_codec::operation::{DecodedCreateTask, DecodedOperation};
use novarocks_rpc_codec::{FieldPath, ProtocolError, ProtocolErrorKind};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

/// The generated package preflight over every create's package carrier.
pub struct StaticPackageAdmission {
    model: Arc<FragmentDecodeResourceModel>,
    limits: DecodeProjectionLimits,
}

impl StaticPackageAdmission {
    /// `model` is the process's one decode model, shared with the package
    /// receiver. `limits` must be that receiver's own generated-layout
    /// admission (`PackageDecodeLimits::wire`), so a package this gate admits
    /// is one the winner's first decode step admits too.
    pub fn new(model: Arc<FragmentDecodeResourceModel>, limits: DecodeProjectionLimits) -> Self {
        Self { model, limits }
    }

    /// Bounds the package of every decoded create in one ordinary batch.
    ///
    /// The first refusal refuses the whole batch, exactly as the codec's own
    /// carrier bound does, so no item of it reaches its owner.
    pub(crate) fn admit_ordinary_batch(
        &self,
        operations: &[DecodedOperation],
        path: FieldPath,
    ) -> Result<(), ProtocolError> {
        for (index, operation) in operations.iter().enumerate() {
            let DecodedOperation::CreateTask(create) = operation else {
                continue;
            };
            self.admit_create(
                create,
                path.clone()
                    .field("operations")
                    .index(index)
                    .field("create_task")
                    .field("fragment_package"),
            )?;
        }
        Ok(())
    }

    fn admit_create(
        &self,
        create: &DecodedCreateTask,
        path: FieldPath,
    ) -> Result<(), ProtocolError> {
        self.model
            .preflight(
                create.input().fragment_package().bytes(),
                self.limits,
                &IngressPreflightControl,
            )
            .map(|_| ())
            .map_err(|error| package_refusal(path, error))
    }
}

/// The package preflight extends the ingress decode, which observes neither a
/// clock nor a cancellation. The existing carrier byte admission bounds this
/// scan; decoder depth and checked arithmetic remain implementation boundaries.
/// Resource projection here grants no allocation and adds no separate quota.
struct IngressPreflightControl;

impl PureCompileControl for IngressPreflightControl {
    fn checkpoint(&self, _phase: CompilePhase, _units: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn package_refusal(path: FieldPath, error: ResourceModelError) -> ProtocolError {
    match error {
        ResourceModelError::Control(cause) => ProtocolError::new(
            path,
            ProtocolErrorKind::CompileControl(cause.clone()),
            cause.to_string(),
        ),
        // A schema refusal is fail-closed rather than waved through: the
        // model that admitted nothing cannot admit this package either.
        other => ProtocolError::new(
            path,
            ProtocolErrorKind::OutOfRange,
            format!("fragment package exceeds its receiver resource admission: {other}"),
        ),
    }
}
