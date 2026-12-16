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

//! Whole-slot copies are synchronous. A proof is scoped to the actual
//! source column and destination column of this invocation, never to a row.

use arrow_schema::DataType;
use std::alloc::Layout;

use super::super::RowFailure;
use super::{
    Binding, NestedValue,
    input::child,
    output::{Column, Context, check_span},
};
use crate::{FunctionValueType, KernelFailure, kernel_control::invalid};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CopyRule {
    Exact,
    Project,
}

// Both bindings are validated. Their semantic domains, field names and all
// child NULL promises have already been compared. Only offset widths and
// layouts of ordinary string/binary values may vary.
fn projectable(
    source: Binding<'_>,
    target: Binding<'_>,
    ctx: Context<'_, '_>,
) -> Result<bool, KernelFailure> {
    ctx.work.charge(1)?;
    use DataType::*;
    match (source.data_type(), target.data_type()) {
        (List(_) | LargeList(_), List(_) | LargeList(_)) | (Struct(_), Struct(_)) => {}
        (FixedSizeList(_, a), FixedSizeList(_, b)) if a == b => {}
        (Map(_, a), Map(_, b)) if a == b => {}
        (left, right) => {
            if source
                .value_type()
                .kind()
                .ordinary_byte_execution_layout()
                .is_some()
            {
                return Ok(crate::cast::same_byte_layout_family(left, right));
            }
            return novarocks_scalar_types::arrow_data_types_exact_observed(left, right, || {
                ctx.work.charge(1)
            });
        }
    }
    for i in 0..source.value_type().child_count() {
        if !projectable(child(source, i)?, child(target, i)?, ctx)? {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Column {
    pub(super) fn check_source(
        &mut self,
        binding: Binding<'_>,
        source: NestedValue<'_, '_>,
        ctx: Context<'_, '_>,
        rule: CopyRule,
    ) -> Result<(), KernelFailure> {
        // Bound columns have stable addresses for the selection loop. No
        // pointer is dereferenced or retained in the published result.
        if std::ptr::from_ref(source.work).addr() != std::ptr::from_ref(ctx.work).addr() {
            return Err(invalid("nested source belongs to another call"));
        }
        let address = std::ptr::from_ref(source.column).addr();
        if !source.temporary {
            for &known in &self.sources {
                ctx.work.charge(1)?;
                if known == (address, rule) {
                    return Ok(());
                }
            }
        }
        let original = source.binding();
        let valid = match rule {
            CopyRule::Exact => original
                .same_physical_binding_ignoring_root_nullability_observed(binding, || {
                    ctx.work.charge(1)
                })?,
            CopyRule::Project => {
                FunctionValueType::borrowed_value_domains_equal_observed(
                    original.value_type(),
                    binding.value_type(),
                    || ctx.work.charge(1),
                )? && projectable(original, binding, ctx)?
            }
        };
        if !valid {
            return Err(invalid("copy requires matching nested value bindings"));
        }
        // A temporary column may reuse a previous row's address.
        if source.temporary {
            return Ok(());
        }
        if self.sources.len() == self.sources.capacity() {
            let next = self
                .sources
                .len()
                .max(1)
                .checked_mul(2)
                .ok_or(KernelFailure::ResourceExhausted)?;
            let layout = Layout::array::<(usize, CopyRule)>(next)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            ctx.work.checkpoints.borrow_mut().flush()?;
            ctx.charge.grow(layout)?;
            self.sources
                .try_reserve_exact(next - self.sources.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            ctx.work.checkpoints.borrow_mut().flush()?;
        }
        self.sources.push((address, rule));
        Ok(())
    }

    pub(super) fn copy_from(
        &mut self,
        binding: Binding<'_>,
        source: NestedValue<'_, '_>,
        ctx: Context<'_, '_>,
        rule: CopyRule,
    ) -> Result<(), RowFailure> {
        self.check_source(binding, source, ctx, rule)?;
        self.copy_checked(binding, source, ctx)
    }

    // The complete declaration was compared by the caller. Each position
    // still has to be reachable, valid for the domain and legal at its slot.
    fn copy_checked(
        &mut self,
        binding: Binding<'_>,
        source: NestedValue<'_, '_>,
        ctx: Context<'_, '_>,
    ) -> Result<(), RowFailure> {
        if source.is_null() {
            return Ok(self.null(binding, false, ctx)?);
        }
        match binding.data_type() {
            ty @ (DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)) => {
                let range = source.range()?;
                check_span(ty, self.children[0].len(), range.len())?;
                for position in range {
                    for (i, column) in self.children.iter_mut().enumerate() {
                        let value = source.child(i, position)?;
                        if i == 0 && matches!(ty, DataType::Map(..)) && value.is_null() {
                            return Err(invalid("map entry contains a NULL key").into());
                        }
                        column.copy_checked(child(binding, i)?, value, ctx)?;
                    }
                }
            }
            DataType::Struct(_) => {
                for (i, column) in self.children.iter_mut().enumerate() {
                    column.copy_checked(
                        child(binding, i)?,
                        source.child(i, source.position)?,
                        ctx,
                    )?;
                }
            }
            _ if let Some(bytes) = &mut self.bytes => {
                bytes.copy(
                    source.column.byte_source()?,
                    source.column.array,
                    source.position,
                    ctx.work,
                )?;
            }
            _ => self.copy_fixed(binding, source, ctx)?,
        }
        Ok(self.close(binding, true, ctx)?)
    }
}
