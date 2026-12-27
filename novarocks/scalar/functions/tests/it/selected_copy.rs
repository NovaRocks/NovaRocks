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

mod broadcast;
mod byte_view_projection;
mod concat_structure;
mod construction;
mod extend;
mod extent_failure;
mod fixed_binary;
mod fixtures;
mod guarded_nested;
mod preflight_byte_interleave;
mod preflight_extend_multi;
mod preflight_interleave;
mod preflight_take;
mod row_conversion;
mod take_host;
mod values_copy;
mod zip;

// Keep the full expected diagnostic independent of the preflight operation.
fn unsupported_detail(ty: &arrow_schema::DataType) -> String {
    novarocks_failure_types::BoundedDetail::truncating_display(format_args!(
        "constant broadcast does not support Arrow carrier {ty:?}"
    ))
    .as_str()
    .to_owned()
}
