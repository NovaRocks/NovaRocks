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

//! Serial Internal domain state moved between application consumers and finite CPU jobs.

use std::sync::Arc;

use novarocks_coordination::delivery::{RetainedRootReply, RootReplyView};
use novarocks_execution_types::root_result::RootResultEnd;

/// The actual Internal domain retains typed sources through its CPU result.
/// Legacy diagnostic-only domains keep their original projection separately.
#[derive(Debug)]
pub enum InternalDomainFailure {
    Diagnostic(String),
    Source(novarocks_failure_types::SharedFailureCause),
}
impl From<String> for InternalDomainFailure {
    fn from(message: String) -> Self {
        Self::Diagnostic(message)
    }
}
impl From<&str> for InternalDomainFailure {
    fn from(message: &str) -> Self {
        Self::Diagnostic(message.to_owned())
    }
}
impl From<novarocks_connector_types::ConnectorError> for InternalDomainFailure {
    fn from(source: novarocks_connector_types::ConnectorError) -> Self {
        Self::Source(novarocks_failure_types::SharedFailureCause::new(source))
    }
}
impl InternalDomainFailure {
    pub fn execution_input(&self) -> Option<crate::execution_error::ExecutionFailureInput> {
        use novarocks_failure_types::FailureProjection;
        let Self::Source(source) = self else {
            return None;
        };
        Some(crate::execution_error::ExecutionFailureInput::new(
            source.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating(
                "statement execution failed in its coordinator",
            ),
            crate::execution_error::ExecutionFailureSite::Coordinator,
        ))
    }
}

/// The consumer chooses both phases before submitting any work. The second
/// phase is admitted only after checked EOF and the required protocol facts.
pub trait RecordDecoder: Send + 'static {
    type Checked: CheckedRecords;
    fn apply_body(&mut self, sequence: u64, body: &[u8]) -> Result<(), InternalDomainFailure>;
    fn check_end(self, end: RootResultEnd) -> Result<Self::Checked, InternalDomainFailure>;
}

pub trait CheckedRecords: Send + 'static {
    type Output: Send + 'static;
    fn finish(self) -> Result<Self::Output, InternalDomainFailure>;
}

#[cfg(not(any(test, feature = "test-support")))]
pub(crate) use packet::InternalDomainSlot;
#[cfg(any(test, feature = "test-support"))]
pub use packet::InternalDomainSlot;
mod packet {
    use super::*;
    // The bounded executor binds one concrete factory at startup. Only its
    // private packet erases the payload. The receiving end keeps D::Output.
    pub trait Collecting: Send {
        fn apply(&mut self, sequence: u64, body: &[u8]) -> Result<(), InternalDomainFailure>;
        fn check(
            self: Box<Self>,
            end: RootResultEnd,
        ) -> Result<Box<dyn Checked>, InternalDomainFailure>;
    }
    impl<D: RecordDecoder> Collecting for D {
        fn apply(&mut self, sequence: u64, body: &[u8]) -> Result<(), InternalDomainFailure> {
            self.apply_body(sequence, body)
        }
        fn check(
            self: Box<Self>,
            end: RootResultEnd,
        ) -> Result<Box<dyn Checked>, InternalDomainFailure> {
            Ok(Box::new((*self).check_end(end)?))
        }
    }
    pub trait Checked: Send {
        fn complete(
            self: Box<Self>,
        ) -> Result<Box<dyn std::any::Any + Send>, InternalDomainFailure>;
    }
    impl<T: CheckedRecords> Checked for T {
        fn complete(
            self: Box<Self>,
        ) -> Result<Box<dyn std::any::Any + Send>, InternalDomainFailure> {
            Ok(Box::new((*self).finish()?))
        }
    }
    pub enum InternalDomainSlot {
        ConnectorCreatorFinished,
        Collecting {
            state: Box<dyn Collecting>,
            #[cfg(any(test, feature = "test-support"))]
            receipt: Option<u64>,
        },
        Eof {
            completion: Box<dyn Checked>,
            #[cfg(any(test, feature = "test-support"))]
            end: RootResultEnd,
        },
        Finished(Box<dyn std::any::Any + Send>),
    }
    impl InternalDomainSlot {
        #[cfg(any(test, feature = "test-support"))]
        pub fn receipt(&self) -> Option<u64> {
            match self {
                Self::Collecting { receipt, .. } => *receipt,
                _ => None,
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        pub fn end(&self) -> Option<RootResultEnd> {
            match self {
                Self::Eof { end, .. } => Some(*end),
                _ => None,
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        pub fn finished(&self) -> bool {
            matches!(self, Self::Finished(_))
        }
        pub fn apply_body(
            self,
            reply: Arc<RetainedRootReply>,
        ) -> Result<Self, InternalDomainFailure> {
            let Self::Collecting { mut state, .. } = self else {
                return Err("internal domain received data after EOF".into());
            };
            let RootReplyView::Data { sequence, body, .. } = reply.outcome() else {
                return Err("internal domain data owner has no data".into());
            };
            let result = state.apply(sequence.get(), body);
            // Release the original reply before reporting local consumption.
            drop(reply);
            result?;
            Ok(Self::Collecting {
                state,
                #[cfg(any(test, feature = "test-support"))]
                receipt: Some(sequence.get() - 1),
            })
        }
        pub fn finish_eof(self, end: RootResultEnd) -> Result<Self, InternalDomainFailure> {
            let Self::Collecting { state, .. } = self else {
                return Err("internal domain received duplicate EOF".into());
            };
            Ok(Self::Eof {
                completion: state.check(end)?,
                #[cfg(any(test, feature = "test-support"))]
                end,
            })
        }
        pub fn finish(self) -> Result<Self, InternalDomainFailure> {
            let Self::Eof { completion, .. } = self else {
                return Err("internal completion requires its checked EOF".into());
            };
            Ok(Self::Finished(completion.complete()?))
        }
        pub fn into_output<T: Send + 'static>(self) -> Result<T, String> {
            let Self::Finished(value) = self else {
                return Err("internal consumer has no completed result".into());
            };
            value
                .downcast::<T>()
                .map(|v| *v)
                .map_err(|_| "internal result does not match its original consumer".to_string())
        }
    }
}
