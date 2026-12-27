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

use std::sync::Arc;

use arrow::array::{ArrayRef, LargeBinaryArray, StringArray};
use novarocks_result_render::{ArrowTrinoJsonEncoder, BoundedClientRowEncoder, RenderTurnStatus};
use novarocks_result_types::{RenderPresentation as P, RenderType as N};

use crate::fixtures::{f, json_value, prepare};

#[test]
fn input_backing_remains_until_actual_encoder_exit() {
    let text = "x".repeat(200_000);
    let doc = json_value(&format!("\"{text}\""));
    let inputs: [(ArrayRef, N); 2] = [
        (Arc::new(StringArray::from(vec![text])), N::String),
        (
            Arc::new(LargeBinaryArray::from(vec![doc.as_slice()])),
            N::Json,
        ),
    ];
    for (array, kind) in inputs {
        let weak = Arc::downgrade(&array);
        let (schema, batch) = prepare(array, f(kind, P::TrinoValue));
        let mut e = ArrowTrinoJsonEncoder::try_new(schema, batch).unwrap();
        let turn = e.step(&mut [0; 100]).unwrap();
        assert_ne!(turn.status, RenderTurnStatus::InputComplete);
        e.cancel();
        let mut output = [0u8; 100];
        assert!(e.step(&mut output).is_err());
        assert_eq!(output, [0; 100]);
        assert!(weak.upgrade().is_some(), "cancel is not physical release");
        drop(e);
        assert!(weak.upgrade().is_none());
    }
}
