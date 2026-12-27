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
use super::{
    aggregate_basic_owner::{self, BasicOwner},
    aggregate_public_hll as hll, aggregate_public_qdigest as qdigest,
    aggregate_public_setdigest as setdigest, aggregate_public_tdigest as tdigest,
};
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
                .state(hll::STATE_FORMAT)
                .installed(
                    aggregate_basic_owner::effects(),
                    PureKernelAbi::AggregateWindowV1,
                )?,
        );
    }
    registration::install(builder, entries, hll::definition)?;

    register_setdigest(builder)?;

    let mut builds = Vec::new();
    for (signature, input, domain, arity, display, description) in [
        (
            "(bigint)->qdigest(bigint)",
            &DataType::Int64,
            ValueLogicalType::QDigestBigint,
            1,
            &[("bigint", "qdigest(bigint)")],
            "Returns a qdigest from the set of bigints",
        ),
        (
            "(bigint,bigint)->qdigest(bigint)",
            &DataType::Int64,
            ValueLogicalType::QDigestBigint,
            2,
            &[("bigint, bigint", "qdigest(bigint)")],
            "Returns a qdigest from the set of bigints",
        ),
        (
            "(bigint,bigint,double)->qdigest(bigint)",
            &DataType::Int64,
            ValueLogicalType::QDigestBigint,
            3,
            &[("bigint, bigint, double", "qdigest(bigint)")],
            "Returns a qdigest from the set of bigints",
        ),
        (
            "(real)->qdigest(real)",
            &DataType::Float32,
            ValueLogicalType::QDigestReal,
            1,
            &[("real", "qdigest(real)")],
            "Returns a qdigest from the set of reals",
        ),
        (
            "(real,bigint)->qdigest(real)",
            &DataType::Float32,
            ValueLogicalType::QDigestReal,
            2,
            &[("real, bigint", "qdigest(real)")],
            "Returns a qdigest from the set of reals",
        ),
        (
            "(real,bigint,double)->qdigest(real)",
            &DataType::Float32,
            ValueLogicalType::QDigestReal,
            3,
            &[("real, bigint, double", "qdigest(real)")],
            "Returns a qdigest from the set of reals",
        ),
        (
            "(double)->qdigest(double)",
            &DataType::Float64,
            ValueLogicalType::QDigestDouble,
            1,
            &[("double", "qdigest(double)")],
            "Returns a qdigest from the set of doubles",
        ),
        (
            "(double,bigint)->qdigest(double)",
            &DataType::Float64,
            ValueLogicalType::QDigestDouble,
            2,
            &[("double, bigint", "qdigest(double)")],
            "Returns a qdigest from the set of doubles",
        ),
        (
            "(double,bigint,double)->qdigest(double)",
            &DataType::Float64,
            ValueLogicalType::QDigestDouble,
            3,
            &[("double, bigint, double", "qdigest(double)")],
            "Returns a qdigest from the set of doubles",
        ),
    ] {
        builds.push(
            Aggregate::exact("qdigest_agg", arity, signature)
                .meaning(AggregateSemantics::QDigestAgg)
                .qdigest_build(input, domain)
                .ordered()
                .display(display)
                .description(description)
                .required_state()
                .state(qdigest::STATE_FORMAT)
                .installed(
                    aggregate_basic_owner::effects(),
                    PureKernelAbi::AggregateWindowV1,
                )?,
        );
    }
    registration::install(builder, builds, |name, declaration, resolver| {
        aggregate_basic_owner::build(name, declaration, resolver, qdigest::Operation::Build)
    })?;
    let mut digests = Vec::new();
    for (arity, signature, display) in [
        (1, "(double)->tdigest", &[("double", "tdigest")]),
        (
            2,
            "(double,double)->tdigest",
            &[("double, double", "tdigest")],
        ),
    ] {
        digests.push(
            Aggregate::exact("tdigest_agg", arity, signature)
                .meaning(AggregateSemantics::TDigestAgg)
                .uniform(&Float64)
                .display(display)
                .required_state()
                .state(tdigest::STATE_FORMAT)
                .installed(
                    aggregate_basic_owner::effects(),
                    PureKernelAbi::AggregateWindowV1,
                )?,
        );
    }
    registration::install(builder, digests, |name, declaration, resolver| {
        aggregate_basic_owner::build(name, declaration, resolver, tdigest::Operation::Build)
    })?;
    let tdigest_merge = Aggregate::exact("merge", 1, "(tdigest)->tdigest")
        .meaning(AggregateSemantics::MergeTDigest)
        .nominal_input(ValueLogicalType::TDigest)
        .display(&[("tdigest", "tdigest")])
        .required_state()
        .state(tdigest::STATE_FORMAT)
        .installed(
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
        )?;
    let hll_merge = Aggregate::exact("merge", 1, "(hyperloglog)->hyperloglog")
        .meaning(AggregateSemantics::MergeHyperLogLog)
        .nominal_input(ValueLogicalType::HyperLogLog)
        .display(&[("HyperLogLog", "HyperLogLog")])
        .required_state()
        .state(hll::STATE_FORMAT)
        .installed(
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
        )?;
    let qdigest_merge = Aggregate::exact("merge", 1, "(qdigest(V))->qdigest(V)")
        .meaning(AggregateSemantics::MergeQDigest)
        .qdigest_merge()
        .ordered()
        .display(&[("qdigest(V)", "qdigest(V)")])
        .description("Merges the input quantile digests into a single quantile digest")
        .required_state()
        .state(qdigest::STATE_FORMAT)
        .installed(
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
        )?;
    registration::install(
        builder,
        [hll_merge, qdigest_merge, tdigest_merge],
        |name, declaration, resolver| {
            let hll = BasicOwner::new(declaration.clone(), resolver.clone(), hll::Operation::Merge);
            let tdigest = BasicOwner::new(
                declaration.clone(),
                resolver.clone(),
                tdigest::Operation::Merge,
            );
            let qdigest = BasicOwner::new(declaration, resolver.clone(), qdigest::Operation::Merge);
            let invalid = |error: PureCatalogError| FunctionCatalogError::InvalidStableIdentity {
                subject: "digest merge overloads",
                value: error.to_string().into(),
            };
            let routes = [
                PureAggregateWindowRoute::try_new(
                    resolver.overload_for(AggregateSemantics::MergeHyperLogLog),
                    hll.clone(),
                )
                .map_err(invalid)?,
                PureAggregateWindowRoute::try_new(
                    resolver.overload_for(AggregateSemantics::MergeQDigest),
                    qdigest,
                )
                .map_err(invalid)?,
                PureAggregateWindowRoute::try_new(
                    resolver.overload_for(AggregateSemantics::MergeTDigest),
                    tdigest,
                )
                .map_err(invalid)?,
            ];
            FunctionDefinition::try_new_pure_aggregate_window_routes(
                name,
                resolver.visibility(),
                hll,
                routes,
            )
            .map_err(invalid)
        },
    )
}

fn register_setdigest(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let constructor = Aggregate::exact("make_set_digest", 1, "(T)->setdigest")
        .meaning(AggregateSemantics::MakeSetDigest)
        .display(&[("T", "setdigest")])
        .required_state()
        .state(setdigest::STATE_FORMAT)
        .installed(
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
        )?;
    registration::install(builder, [constructor], |name, declaration, resolver| {
        aggregate_basic_owner::build(name, declaration, resolver, setdigest::Operation::Build)
    })?;

    let merge = Aggregate::exact("merge_set_digest", 1, "(setdigest)->setdigest")
        .meaning(AggregateSemantics::MergeSetDigest)
        .nominal_input(ValueLogicalType::SetDigest)
        .display(&[("setdigest", "setdigest")])
        .required_state()
        .state(setdigest::STATE_FORMAT)
        .installed(
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
        )?;
    registration::install(builder, [merge], |name, declaration, resolver| {
        aggregate_basic_owner::build(name, declaration, resolver, setdigest::Operation::Merge)
    })
}
