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

//! Typed private-connector failures at the pure compilation boundary. Control
//! failures must not be erased into connector diagnostics or row-data errors.

use novarocks_scalar_types::CompileControlError;
use std::{error::Error, fmt};

#[derive(Debug)]
pub enum PureConnectorCompileError<E: Error> {
    Connector(E),
    Control(CompileControlError),
}
impl<E: Error> fmt::Display for PureConnectorCompileError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connector(error) => fmt::Display::fmt(error, f),
            Self::Control(error) => fmt::Display::fmt(error, f),
        }
    }
}
impl<E: Error + 'static> Error for PureConnectorCompileError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Connector(source) => Some(source),
            Self::Control(source) => Some(source),
        }
    }
}

impl<E: Error> From<CompileControlError> for PureConnectorCompileError<E> {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

// Preserve original contract failures as ordinary connector failures, including
// the writer law's ResourceExhausted diagnostics. Numeric/control refusals use
// the separate typed From<CompileControlError> implementation above.
impl From<crate::ConnectorError> for PureConnectorCompileError<crate::ConnectorError> {
    fn from(error: crate::ConnectorError) -> Self {
        Self::Connector(error)
    }
}
