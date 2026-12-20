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

use novarocks_plan_codec::physical_binding_v2::{
    BindingCodecError as Error,
    testkit::{CAUSES, materialize::Control},
};
use novarocks_scalar_types::CompileControlError;

pub(crate) fn prefixes(
    call: impl Fn(&Control, Option<(usize, CompileControlError)>) -> Result<(), Error>,
    success: bool,
) {
    let baseline = Control::default();
    assert_eq!(call(&baseline, None).is_ok(), success);
    let trace = baseline.trace();
    assert!(!trace.is_empty());
    for at in 0..trace.len() {
        for cause in CAUSES {
            let control = Control::default();
            assert!(
                matches!(call(&control, Some((at,cause.clone()))), Err(Error::Control(actual)) if actual == cause)
            );
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}
