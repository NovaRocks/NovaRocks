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

use novarocks_query::engine_error::EngineErrorCode;

#[test]
fn unsupported_compiled_shape_code_round_trips() {
    let code = EngineErrorCode::UnsupportedCompiledShape;
    assert_eq!(code.as_str(), "UnsupportedCompiledShape");
    assert_eq!(EngineErrorCode::parse(code.as_str()), Some(code));
}

#[test]
fn unsupported_position_delete_descriptor_code_round_trips() {
    assert_eq!(
        EngineErrorCode::UnsupportedPositionDeleteDescriptor.as_str(),
        "UnsupportedPositionDeleteDescriptor"
    );
    assert_eq!(
        EngineErrorCode::parse("UnsupportedPositionDeleteDescriptor"),
        Some(EngineErrorCode::UnsupportedPositionDeleteDescriptor)
    );
}
