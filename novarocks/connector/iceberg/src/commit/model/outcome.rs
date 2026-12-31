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

//! Publication evidence and bounded cleanup are separate results.

use super::{ObjectIdentity, OperationToken};
use novarocks_connector_api::connector::ConnectorMutationFailure;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CleanupRemainingReason {
    BudgetExhausted,
    DeleteFailed(String),
    BridgeInterrupted(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemainingArtifact {
    pub object: ObjectIdentity,
    pub reason: CleanupRemainingReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergCleanupReport {
    Complete {
        deleted: usize,
    },
    /// Local I/O has exited. Only the service can reclaim these candidates.
    /// The service's policy and the objects' subsequent existence are unknown.
    TableBucketRetained {
        objects: Vec<ObjectIdentity>,
    },
    Partial {
        deleted: usize,
        remaining: Vec<RemainingArtifact>,
    },
    /// A possibly sent publication keeps every object until adjudication.
    NotAttempted,
    /// An ambiguous stage ID observation permanently withholds deletion authority.
    Withheld {
        reason: String,
    },
}

impl IcebergCleanupReport {
    pub(crate) fn locally_settled(&self) -> bool {
        matches!(
            self,
            Self::Complete { .. } | Self::TableBucketRetained { .. }
        )
    }

    /// Cleanup-only diagnostic projection. A KnownCommitted caller must keep
    /// this separate from necessary business finalization; exact remaining
    /// identities stay in this report on the original publication journal.
    pub(crate) fn finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailureKind, ExternalMutationFinalization,
        };
        match self {
            Self::Complete { .. } | Self::TableBucketRetained { .. } => {
                ExternalMutationFinalization::Complete
            }
            Self::Partial { deleted, remaining } => {
                ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    format!(
                        "Iceberg owned artifact cleanup incomplete: deleted={deleted}, remaining={remaining:?}"
                    ),
                ))
            }
            Self::Withheld { reason } => {
                ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Internal,
                    format!("Iceberg owned artifact cleanup withheld: {reason}"),
                ))
            }
            Self::NotAttempted => {
                ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "Iceberg owned artifact cleanup completion was not attempted",
                ))
            }
        }
    }
}

#[derive(Debug)]
pub enum PublicationOutcome<Proof, Evidence> {
    Committed(Proof),
    KnownUncommitted(ConnectorMutationFailure),
    Unknown {
        failure: ConnectorMutationFailure,
        #[expect(
            dead_code,
            reason = "Retains exact connector evidence for later adjudication of an unknown publication."
        )]
        evidence: Evidence,
        #[cfg_attr(
            not(test),
            expect(
                dead_code,
                reason = "Retains the original operation identity in the unknown publication report."
            )
        )]
        operation: OperationToken,
    },
}

#[derive(Debug)]
pub struct PublicationReport<Proof, Evidence> {
    pub publication: PublicationOutcome<Proof, Evidence>,
    pub cleanup: IcebergCleanupReport,
}
