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

use novarocks_local_program::*;
use std::num::{NonZeroU32, NonZeroUsize};

#[test]
fn compile_profile_keeps_effective_widths_explicit() {
    let profile = CompileProfile::new(
        NonZeroUsize::new(4).unwrap(),
        Some(NonZeroUsize::new(1).unwrap()),
        LayoutIdentity::from_sha256([7; 32]),
        KernelAbiVersion::new(NonZeroU32::new(1).unwrap()),
    );
    assert_eq!(profile.pipeline_dop().get(), 4);
    assert_eq!(profile.root_sink_dop().unwrap().get(), 1);
    assert_eq!(profile.layout().sha256(), [7; 32]);
    assert_eq!(profile.kernel_abi().get(), 1);
}
