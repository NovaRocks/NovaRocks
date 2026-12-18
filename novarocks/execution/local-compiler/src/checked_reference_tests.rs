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

use super::*;
use crate::testkit::fragment::*;
use arrow_array::Array;
use arrow_schema::{DataType, Field};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_physical_plan::{
    FragmentBuilder, FragmentPackage, FragmentPackageInput, FragmentSink, NodeId,
    PipelineDopDomain, ResultField, ResultPort,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};
fn functions() -> PureEngineFunctionCatalog {
    crate::test_catalogue::rng_subset()
}

#[path = "sort_lowering_tests.rs"]
mod sort_lowering_tests;

#[path = "topn_lowering_tests.rs"]
mod topn_lowering_tests;
