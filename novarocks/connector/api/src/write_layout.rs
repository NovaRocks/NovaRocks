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

use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorWriteLayoutRecipeDraft, PureConnectorCompileError,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::error::Error;

pub trait ConnectorWriteLayoutRecipeCompiler: Send + Sync {
    type Error: Error + 'static;

    fn compile_private(
        &self,
        draft: &ConnectorWriteLayoutRecipeDraft,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteLayoutRecipeDraft, PureConnectorCompileError<Self::Error>>;
}

#[derive(Clone, Debug)]
pub struct ConnectorWriteLayoutRecipe(ConnectorWriteLayoutRecipeDraft);

impl ConnectorWriteLayoutRecipe {
    pub const fn draft(&self) -> &ConnectorWriteLayoutRecipeDraft {
        &self.0
    }

    pub(crate) fn compile<E: Error + 'static>(
        draft: &ConnectorWriteLayoutRecipeDraft,
        compiler: &dyn ConnectorWriteLayoutRecipeCompiler<Error = E>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, crate::PureConnectorProgramError<E>> {
        use crate::PureConnectorProgramError as Failure;
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        let result = (|| {
            work.flush()?;
            let canonical = compiler
                .compile_private(draft, work.control())
                .map_err(|failure| match failure {
                    PureConnectorCompileError::Connector(error) => Failure::Connector(error),
                    PureConnectorCompileError::Control(error) => Failure::Control(error),
                })?;
            if canonical.binding() != draft.binding()
                || canonical.payload().header() != draft.payload().header()
            {
                return Err(Failure::Contract(public_facts_changed()));
            }
            if !std::ptr::eq(canonical.inputs(), draft.inputs()) {
                if canonical.inputs().len() != draft.inputs().len() {
                    return Err(Failure::Contract(public_facts_changed()));
                }
                for (input, expected) in canonical.inputs().iter().zip(draft.inputs()) {
                    work.step()?;
                    if input != expected {
                        return Err(Failure::Contract(public_facts_changed()));
                    }
                }
            }
            Ok(Self(canonical))
        })();
        work.finish_result(result, Failure::Control)
    }
}

fn public_facts_changed() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "write layout recipe public facts changed during connector canonicalization",
    )
}
