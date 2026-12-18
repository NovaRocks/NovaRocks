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

use novarocks_failure_types::FailureEvidence;
use novarocks_failure_types::FailureProjection;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileControlError, SemanticParameterError, owned_resources::btree::BTreeResourceError,
};
use std::error::Error;

#[test]
fn physical_projection_delegates_original_tree_resource_and_control_sources() {
    let error = FragmentPackageError::Requests(CallRequestError::ConstructionTree(
        BTreeResourceError::Arithmetic("cancelled numeric overflow"),
    ));
    assert_eq!(
        error.failure_fact(),
        BTreeResourceError::Arithmetic("a different spelling").failure_fact()
    );
    assert!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<BTreeResourceError>()
    );
    let stopped = FragmentPackageError::Pruning(FrozenPruningError::Structure(
        PruningStructureError::Control(CompileControlError::Cancelled),
    ));
    assert_eq!(
        stopped.failure_fact().evidence(),
        FailureEvidence::StopObservation
    );
    assert!(
        stopped
            .source()
            .unwrap()
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<CompileControlError>()
    );
    let params = FragmentPackageError::Parameter(SemanticParameterError::TooManyParameters);
    assert_eq!(
        params.failure_fact(),
        SemanticParameterError::TooManyParameters.failure_fact()
    );
    assert!(params.failure_fact().resource().unwrap().limit.unwrap() > 0);
}
