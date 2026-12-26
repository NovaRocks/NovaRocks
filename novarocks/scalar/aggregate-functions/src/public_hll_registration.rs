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

//! Public digest values and their internal exchange envelopes are different domains.

use super::registration::{self, Aggregate};
use super::{aggregate_basic_owner, aggregate_public_hll};
use arrow_schema::DataType;
use novarocks_functions::*;
use novarocks_scalar_types::ValueLogicalType;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use DataType::{Float64, Int64, Utf8};
    let mut entries = Vec::new();
    for (signature, input, display) in [
        (
            "(bigint)->hyperloglog",
            &Int64,
            &[("bigint", "HyperLogLog")],
        ),
        (
            "(double)->hyperloglog",
            &Float64,
            &[("double", "HyperLogLog")],
        ),
        (
            "(varchar(x))->hyperloglog",
            &Utf8,
            &[("varchar(x)", "HyperLogLog")],
        ),
    ] {
        entries.push(
            Aggregate::exact("approx_set", 1, signature)
                .meaning(AggregateSemantics::ApproxSet)
                .uniform(input)
                .display(display)
                .required_state()
                .state(aggregate_public_hll::STATE_FORMAT)
                .installed(
                    aggregate_basic_owner::effects(),
                    PureKernelAbi::AggregateWindowV1,
                )?,
        );
    }
    registration::install(builder, entries, aggregate_public_hll::definition)?;
    Aggregate::exact("merge", 1, "(hyperloglog)->hyperloglog")
        .meaning(AggregateSemantics::MergeHyperLogLog)
        .nominal_input(ValueLogicalType::HyperLogLog)
        .display(&[("HyperLogLog", "HyperLogLog")])
        .required_state()
        .state(aggregate_public_hll::STATE_FORMAT)
        .install(
            builder,
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
            aggregate_public_hll::definition,
        )
}
