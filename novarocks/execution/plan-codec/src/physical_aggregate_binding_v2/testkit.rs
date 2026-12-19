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

//! Aggregate header inputs and control traces shared by public and private lookups.

use crate::physical_binding_v2::{
    BindingCodecError, PreparedFunctionBindingHeaders, prepare_function_binding_headers,
    testkit::{CAUSES, FUNCTION_SOURCE, Setup, limits},
};
use crate::physical_type_v2::{
    DecodedTypeTable, TypeProjectionLimits, decode_type_table, encode_type_table,
};
use arrow::datatypes::{DataType, Field};
use novarocks_proto::{physical_control_v2, physical_package_v2 as wire};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, ValueLogicalType,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

pub const SOURCE: usize = 512 * 1024;

#[derive(Default)]
pub struct Control {
    pub active: AtomicBool,
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
    pub stop: Option<(usize, CompileControlError)>,
}
impl Control {
    pub fn activate(&self) {
        self.active.store(true, Ordering::SeqCst);
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Decode);
        assert!(units <= 256);
        // Fixture setup uses this same original control without injecting a
        // refusal. The tested stage starts only after its prerequisites exist.
        if !self.active.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after primary refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn types() -> DecodedTypeTable {
    let child =
        Field::new("nested", DataType::Int32, false).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            "original".into(),
            "retained".into(),
        )]));
    let values = [
        (
            0,
            FunctionValueType::new(DataType::Struct(vec![Arc::new(child)].into()), true),
        ),
        (
            u32::MAX,
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Json,
            )
            .unwrap(),
        ),
    ];
    let limits = TypeProjectionLimits {
        max_definitions: 32,
        max_expanded_nodes: 128,
        max_string_bytes: 4096,
    };
    let wire = encode_type_table(&values, limits, &Setup).unwrap();
    decode_type_table(&wire, limits, &Setup).unwrap()
}

pub fn functions() -> Vec<wire::FunctionBindingDefinition> {
    [
        (u32::MAX, wire::FunctionKind::Scalar),
        (0, wire::FunctionKind::Aggregate),
        (9, wire::FunctionKind::Window),
    ]
    .into_iter()
    .map(|(id, kind)| wire::FunctionBindingDefinition {
        id,
        function_id: "source/function".into(),
        overload_id: "source/overload".into(),
        kind: kind as i32,
        arguments: vec![],
        result: Some(wire::function_binding_definition::Result::ScalarValueTypeId(0)),
    })
    .collect()
}

pub fn with_functions<T>(
    control: &Control,
    run: impl FnOnce(&PreparedFunctionBindingHeaders<'_>) -> T,
) -> T {
    let types = types();
    let definitions = functions();
    let token =
        prepare_function_binding_headers(&definitions, &types, FUNCTION_SOURCE, limits(), control)
            .unwrap();
    run(&token)
}

pub fn definition(id: u32, phase: wire::aggregate_phase::Kind) -> wire::AggregateBindingDefinition {
    wire::AggregateBindingDefinition {
        state_capability: wire::AggregateStateCapability::Mergeable as i32,
        state_interpretation: None,
        id,
        function_binding_id: Some(0),
        phase: Some(wire::AggregatePhase { kind: Some(phase) }),
        logical_argument_count: 0,
        intermediate_value_type_id: Some(0),
        state_format: "aggregate/state-v1".into(),
        state_argument_contract:
            novarocks_proto::common::AggregateStateArgumentContract::ExactSignature as i32,
    }
}

pub fn definitions() -> Vec<wire::AggregateBindingDefinition> {
    let mut final_state = definition(
        u32::MAX,
        wire::aggregate_phase::Kind::Final(physical_control_v2::Empty {}),
    );
    final_state.intermediate_value_type_id = Some(u32::MAX);
    vec![
        final_state,
        definition(
            0,
            wire::aggregate_phase::Kind::Single(physical_control_v2::Empty {}),
        ),
        definition(
            9,
            wire::aggregate_phase::Kind::Intermediate(physical_control_v2::Empty {}),
        ),
        definition(
            5,
            wire::aggregate_phase::Kind::Partial(physical_control_v2::Empty {}),
        ),
    ]
}

pub fn prefixes(
    call: impl Fn(&Control) -> Result<(), BindingCodecError>,
    success: bool,
    all: bool,
) {
    let good = Control::default();
    assert_eq!(call(&good).is_ok(), success);
    let trace = good.trace.lock().unwrap().clone();
    assert!(!trace.is_empty());
    for (at, (_, units)) in trace.iter().enumerate() {
        if !all && at != 0 && at + 1 != trace.len() && *units != 256 {
            continue;
        }
        for cause in CAUSES {
            let control = Control {
                active: AtomicBool::new(false),
                trace: Mutex::new(vec![]),
                stop: Some((at, cause.clone())),
            };
            assert!(
                matches!(call(&control), Err(BindingCodecError::Control(actual)) if actual == cause),
                "refusal at {at}: {cause:?}"
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}
