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

//! Restore an SDK reader under the worker's own range and memory grants.
use crate::{
    access::Installation,
    domain::{PaimonReadView, PaimonSplit},
    file_io::sdk_error,
    recipe::invalid,
    resources::ReaderBudget,
};
use arrow::record_batch::RecordBatch;
use futures::{StreamExt, stream::BoxStream};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_fs::FileRangeBinding;
use std::sync::Arc;

pub type Batches = BoxStream<'static, Result<RecordBatch, Error>>;

fn check(
    view: &PaimonReadView,
    split: &PaimonSplit,
    installation: &Installation,
) -> Result<(), Error> {
    view.columns()?;
    crate::read_layout::admit_split(&split.unit)?;
    let recipe = &view.recipe;
    if view.id != split.id
        || view.snapshot_id() != Some(split.snapshot_id())
        || split.unit.partition().arity() as usize != recipe.schema.partition_keys().len()
        || !recipe.matches(installation.handle())
    {
        return Err(invalid());
    }
    let confined = |path: &str| -> Result<(), Error> {
        installation.warehouse().relative(path)?;
        if !path
            .strip_prefix(&recipe.location)
            .is_some_and(|tail| tail.starts_with('/'))
        {
            return Err(Error::new(
                Kind::PermissionDenied,
                "Paimon path is outside the selected table",
            ));
        }
        Ok(())
    };
    confined(split.unit.bucket_path())?;
    for f in split.unit.data_files() {
        if f.schema_id > view.schema_id() {
            return Err(invalid());
        }
        for path in f.collect_files(split.unit.bucket_path()) {
            confined(&path)?;
        }
    }
    for d in split
        .unit
        .data_deletion_files()
        .unwrap_or_default()
        .iter()
        .flatten()
    {
        confined(d.path())?;
    }
    Ok(())
}

pub fn open(
    installation: &Arc<Installation>,
    request: ConnectorRequestContext,
    ranges: FileRangeBinding,
    budget: &ReaderBudget,
    view: &PaimonReadView,
    split: &PaimonSplit,
) -> Result<Batches, Error> {
    Ok(start(installation, request, ranges, budget, view, split)?.0)
}

pub(crate) fn start(
    installation: &Arc<Installation>,
    request: ConnectorRequestContext,
    ranges: FileRangeBinding,
    budget: &ReaderBudget,
    view: &PaimonReadView,
    split: &PaimonSplit,
) -> Result<(Batches, crate::file_io::ManagedIo), Error> {
    request.original_operation_control().check_active()?;
    check(view, split, installation)?;
    let io = installation.open(request, Some(ranges))?;
    let table = view.table(installation, &io)?;
    let mut builder = view.builder(&table)?;
    let max = view
        .recipe
        .schema
        .core_options()
        .parquet_row_group_max_inflight_bytes()
        .map_err(sdk_error)?;
    let row_groups = paimon::arrow::ReadBudget::new(1, max).map_err(sdk_error)?;
    builder.with_parquet_read_budget(Arc::new(
        row_groups.with_resources(budget.context().clone()),
    ));
    let reader = builder
        .new_read()
        .map_err(sdk_error)?
        .with_resources(budget.context().clone());
    let batches = reader
        .to_arrow(std::slice::from_ref(split.unit.as_ref()))
        .map_err(sdk_error)?;
    Ok((batches.map(|result| result.map_err(sdk_error)).boxed(), io))
}

/// Unfiltered reference scan over the very same pinned table, for the
/// explicit fixture test only. No projection, host Split codec or grouping.
#[cfg(feature = "testkit")]
pub async fn sdk_reference(
    installation: &Arc<Installation>,
    request: ConnectorRequestContext,
    view: &PaimonReadView,
) -> Result<Batches, Error> {
    let io = installation.open(request, None)?;
    let table = view.table(installation, &io)?;
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.map_err(sdk_error)?;
    let stream = builder
        .new_read()
        .map_err(sdk_error)?
        .to_arrow(plan.splits())
        .map_err(sdk_error)?;
    Ok(stream
        .map(move |result| {
            let _keep = &io;
            result.map_err(sdk_error)
        })
        .boxed())
}

/// Check actual SDK Split order and early stop on the two-commit fixture.
#[cfg(feature = "testkit")]
pub async fn check_limit_inputs(
    installation: &Arc<Installation>,
    request: ConnectorRequestContext,
    view: &PaimonReadView,
) -> Result<(), Error> {
    let io = installation.open(request, None)?;
    let table = view.table(installation, &io)?;
    let mut builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.map_err(sdk_error)?;
    if plan.splits().len() != 2 || plan.stats().final_splits != 2 {
        return Err(invalid());
    }
    let read = builder.new_read().map_err(sdk_error)?;
    for (unit, expected) in plan.splits().iter().zip([[1, 2], [3, 4]]) {
        let mut stream = read
            .to_arrow(std::slice::from_ref(unit))
            .map_err(sdk_error)?;
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(sdk_error)?;
            let column = batch
                .column_by_name("order_id")
                .and_then(|a| a.as_any().downcast_ref::<arrow::array::Int32Array>())
                .ok_or_else(invalid)?;
            for id in column.iter() {
                ids.push(id.ok_or_else(invalid)?);
            }
        }
        ids.sort_unstable();
        if ids != expected {
            return Err(invalid());
        }
    }
    builder.with_limit(2);
    let hinted = builder.new_scan().plan().await.map_err(sdk_error)?;
    if !hinted.stats().limit_early_stopped
        || hinted.stats().final_splits != 1
        || hinted.splits() != &plan.splits()[..1]
    {
        return Err(invalid());
    }
    Ok(())
}
