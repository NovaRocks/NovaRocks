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

//! Observe partial acceptance, source boundaries and the private suffix at withdrawal.
use super::*;
use crate::exec::{
    chunk::typed_fixture,
    pipeline::{operator::input_construction::try_runtime_input_construction_factory, pipeline},
};
use crate::runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState};
use novarocks_connector_api::connector::ScanOutputPolicy;
use std::sync::Arc;

#[test]
fn sparse_prefix_retries_only_the_unaccepted_rows_and_discards_them_on_withdrawal() {
    let error = Arc::new(RuntimeErrorState::default());
    let mut control = RuntimeKernelControl::new(error.clone());
    control.bind_construction_factory(
        try_runtime_input_construction_factory(
            pipeline::representation_construction_profile().unwrap(),
            LayoutProbe::new("operator output"),
            error,
        )
        .unwrap(),
    );
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: 4.try_into().unwrap(),
        soft_target_new_column_bytes: 1024,
    });
    let input = || typed_fixture::columns(&[], &[], &[], vec![], 5);
    for withdraw in [false, true] {
        let mut output = BatchedOutput::default();
        output.queue(input(), Some(vec![0, 1, 3]));
        assert!(output.append(pages, &control).unwrap().is_none());
        output.queue(input(), Some(vec![1, 2, 4]));
        assert_eq!(output.append(pages, &control).unwrap().unwrap().len(), 4);
        assert!(output.has_pending());
        if withdraw {
            output.clear();
        }
        assert!(output.append(pages, &control).unwrap().is_none());
        assert_eq!(
            output.flush(&control).unwrap().map(|c| c.len()),
            (!withdraw).then_some(2)
        );
        assert!(output.is_empty());
    }
}
