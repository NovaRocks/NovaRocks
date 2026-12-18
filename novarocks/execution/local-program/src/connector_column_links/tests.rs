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

//! Check individual dictionary fields and the original control at the private connector comparison boundary.

use super::*;
use arrow_schema::{DataType, Field};
use std::{collections::HashMap, sync::Mutex};

struct OriginalControl {
    calls: Mutex<Vec<(CompilePhase, u32)>>,
    refuse_at: Option<usize>,
    cause: CompileControlError,
}
impl OriginalControl {
    fn admitted() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            refuse_at: None,
            cause: CompileControlError::Cancelled,
        }
    }
}
impl PureCompileControl for OriginalControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut calls = self.calls.lock().unwrap();
        calls.push((phase, units));
        if self.refuse_at == Some(calls.len()) {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
#[allow(deprecated)]
fn connector_link_fields_preserve_dictionary_identity_and_connector_metadata() {
    let owner = OriginalControl::admitted();
    let mut work = CompileCheckpoints::try_new(&owner, CompilePhase::LowerProgram).unwrap();
    let node = ProgramNodeId::new(7);
    let dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let expected = Field::new_dict("provider_name", dictionary.clone(), true, 23, true)
        .with_metadata(HashMap::from([
            ("connector.field-id".into(), "17".into()),
            ("connector.extension".into(), "unchanged".into()),
        ]));
    require_field(node, 0, &expected, &expected.clone(), &mut work).unwrap();
    let wrong_id = Field::new_dict("provider_name", dictionary, true, 24, true)
        .with_metadata(expected.metadata().clone());
    for wrong in [
        wrong_id,
        expected.clone().with_name("assignment_alias"),
        expected.clone().with_nullable(false),
        expected.clone().with_metadata(HashMap::new()),
    ] {
        assert_eq!(
            require_field(node, 0, &expected, &wrong, &mut work),
            Err(ConnectorLinkError::FieldMismatch { node, ordinal: 0 })
        );
    }
    work.finish().unwrap();
}

#[test]
#[allow(deprecated)]
fn connector_link_carriers_retain_nested_dictionary_field_attributes() {
    let owner = OriginalControl::admitted();
    let mut work = CompileCheckpoints::try_new(&owner, CompilePhase::LowerProgram).unwrap();
    let field = |id| {
        Field::new_dict(
            "value",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            false,
            id,
            true,
        )
    };
    let expected = DataType::Struct(vec![field(11)].into());
    let actual = FunctionValueType::new(DataType::Struct(vec![field(12)].into()), false);
    let site = ProgramChannelSite::Layout {
        node: ProgramNodeId::new(0),
        role: ProgramChannelLayoutRole::WriterProjection,
        ordinal: 0,
    };
    assert_eq!(
        require_carrier(&expected, &actual, site, &mut work),
        Err(ConnectorLinkError::TypeMismatch(site))
    );
    work.finish().unwrap();
}

#[test]
fn connector_link_opaque_comparison_exit_preserves_all_typed_control_causes() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        // Admission and operation entry succeed; actual comparison's exit
        // refuses even though the fields would produce an ordinary error.
        let owner = OriginalControl {
            refuse_at: Some(3),
            cause: cause.clone(),
            ..OriginalControl::admitted()
        };
        let mut work = CompileCheckpoints::try_new(&owner, CompilePhase::LowerProgram).unwrap();
        let failure = require_field(
            ProgramNodeId::new(0),
            0,
            &Field::new("source", DataType::Int64, false),
            &Field::new("foreign", DataType::Int64, false),
            &mut work,
        )
        .unwrap_err();
        assert_eq!(failure, ConnectorLinkError::Control(cause.clone()));
        assert!(std::error::Error::source(&failure).is_some());
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
        assert_eq!(work.flush(), Err(cause));
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
    }
}
