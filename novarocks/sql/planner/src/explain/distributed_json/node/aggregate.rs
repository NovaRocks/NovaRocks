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

use super::{Context, Description, Result, expression::function_name};
use novarocks_expression_types::RootOrdinal;
use novarocks_physical_plan::{
    AggregateCall, AggregateGrouping, AggregatePhase, FunctionId, SortExpr, ValueId, WindowBound,
    WindowFrame, WindowFrameExclusion, WindowFrameOffset, WindowFrameUnits, WindowSpec,
};

fn phase(phase: AggregatePhase) -> &'static str {
    match phase {
        AggregatePhase::Single => "SINGLE",
        AggregatePhase::Partial => "PARTIAL",
        AggregatePhase::Intermediate => "INTERMEDIATE",
        AggregatePhase::Final => "FINAL",
    }
}

impl Context<'_> {
    pub(super) fn aggregate(
        &self,
        desc: &mut Description,
        group_by: &[(RootOrdinal, ValueId)],
        calls: &[AggregateCall],
        grouping: AggregateGrouping,
    ) -> Result<()> {
        // Group completion and call finalization are independent. An
        // aggregate with no calls only has the former.
        desc.put(
            "grouping",
            match grouping {
                AggregateGrouping::Complete => "COMPLETE",
                AggregateGrouping::Partial => "PARTIAL",
            },
        );
        if let Some(first) = calls.first() {
            let initial = first.binding.phase;
            desc.put(
                "type",
                if calls.iter().all(|call| call.binding.phase == initial) {
                    phase(initial)
                } else {
                    "MIXED"
                },
            );
        }
        self.aggregate_assignments(desc, group_by, calls)
    }

    pub(super) fn aggregate_assignments(
        &self,
        desc: &mut Description,
        group_by: &[(RootOrdinal, ValueId)],
        calls: &[AggregateCall],
    ) -> Result<()> {
        let mut keys = Vec::with_capacity(group_by.len());
        for &(root, output) in group_by {
            let source = self.expression(root)?;
            desc.assignment(self.symbol(output)?, &source);
            keys.push(source);
        }
        desc.put("keys", format!("[{}]", keys.join(", ")));
        let mixed = calls
            .windows(2)
            .any(|pair| pair[0].binding.phase != pair[1].binding.phase);
        for call in calls {
            let mut text = self.invocation(
                &call.binding.function.function_id,
                &call.arguments,
                call.distinct,
                &call.order_by,
            )?;
            if let Some(predicate) = call.filter_root {
                text.push_str(&format!(" FILTER (WHERE {})", self.expression(predicate)?));
            }
            if mixed {
                text.push_str(&format!(" ({})", phase(call.binding.phase)));
            }
            desc.assignment(self.symbol(call.output)?, &text);
        }
        Ok(())
    }

    fn invocation(
        &self,
        function: &FunctionId,
        arguments: &[RootOrdinal],
        distinct: bool,
        order_by: &[SortExpr],
    ) -> Result<String> {
        let name = function_name(function)?;
        let distinct = if distinct { "DISTINCT " } else { "" };
        let mut args = self.expressions(arguments, ", ")?;
        if !order_by.is_empty() {
            args.push_str(" ORDER BY ");
            args.push_str(&self.ordering(order_by)?);
        }
        Ok(format!("{name}({distinct}{args})"))
    }

    pub(super) fn window(&self, desc: &mut Description, spec: &WindowSpec) -> Result<()> {
        if !spec.partition_by.is_empty() {
            let keys = spec
                .partition_by
                .iter()
                .map(|key| self.expression(key.expr))
                .collect::<Result<Vec<_>>>()?;
            desc.put("partitionBy", format!("[{}]", keys.join(", ")));
        }
        if !spec.order_by.is_empty() {
            desc.put("orderBy", self.order_by(&spec.order_by)?);
        }
        for call in &spec.calls {
            let mut text = self.invocation(
                &call.binding.function_id,
                &call.arguments,
                call.distinct,
                &call.order_by,
            )?;
            if call.ignore_nulls {
                text.push_str(" IGNORE NULLS");
            }
            if let Some(frame) = call.frame {
                text.push(' ');
                text.push_str(&self.frame(frame)?);
            }
            desc.assignment(self.symbol(call.output)?, &text);
        }
        Ok(())
    }

    pub(super) fn row_pattern(
        &self,
        desc: &mut Description,
        spec: &novarocks_physical_plan::RowPatternSpec,
    ) -> Result<()> {
        use crate::explain::row_pattern::{
            FoldText, ReadText, output_text, pattern_text, skip_text,
        };
        if !spec.partition_by.is_empty() {
            desc.put("partitionBy", self.list(&spec.partition_by)?);
        }
        if !spec.order_by.is_empty() {
            let keys = spec
                .order_by
                .iter()
                .map(|key| {
                    Ok(format!(
                        "{} {} NULLS {}",
                        self.symbol(key.value)?,
                        crate::explain::completed::sort_direction(key.direction),
                        crate::explain::completed::null_ordering(key.null_ordering)
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            desc.put("orderBy", format!("[{}]", keys.join(", ")));
        }
        desc.details.push(format!(
            "PATTERN {}",
            pattern_text(&spec.pattern, &spec.labels)
        ));
        desc.details.push(output_text(spec.output).to_owned());
        desc.details.push(skip_text(&spec.skip, &spec.labels));
        for read in spec.unit_reads().chain(&spec.measures) {
            let input = read.source.input().map(|input| self.symbol(input));
            let source = ReadText(read, &spec.labels, input.transpose()?);
            desc.assignment(self.symbol(read.output)?, &source.to_string());
        }
        for (call, fold) in spec.calls.iter().zip(&spec.folds) {
            let function = &call.binding.function.function_id;
            let text = self.invocation(function, &call.arguments, false, &[])?;
            let text = FoldText(fold, &spec.labels, text).to_string();
            desc.assignment(self.symbol(call.output)?, &text);
        }
        for (label, condition) in &spec.definitions {
            desc.details.push(format!(
                "{} := {}",
                spec.labels[label.index()],
                self.expression(*condition)?
            ));
        }
        Ok(())
    }

    fn frame(&self, frame: WindowFrame) -> Result<String> {
        let units = match frame.units {
            WindowFrameUnits::Rows => "ROWS",
            WindowFrameUnits::Range => "RANGE",
            WindowFrameUnits::Groups => "GROUPS",
        };
        let exclusion = match frame.exclusion {
            WindowFrameExclusion::NoOthers => "",
            WindowFrameExclusion::CurrentRow => " EXCLUDE CURRENT ROW",
            WindowFrameExclusion::Group => " EXCLUDE GROUP",
            WindowFrameExclusion::Ties => " EXCLUDE TIES",
        };
        let bound = |bound: WindowBound| -> Result<String> {
            let offset = |offset: WindowFrameOffset| -> Result<String> {
                Ok(match offset {
                    WindowFrameOffset::Count(count) => self.expression(count)?,
                    // RANGE has a precomputed boundary, not a distance.
                    WindowFrameOffset::Range {
                        boundary,
                        comparison_key,
                    } => {
                        format!(
                            "boundary {} for {}",
                            self.expression(boundary)?,
                            self.expression(comparison_key)?
                        )
                    }
                })
            };
            Ok(match bound {
                WindowBound::UnboundedPreceding => "UNBOUNDED PRECEDING".into(),
                WindowBound::UnboundedFollowing => "UNBOUNDED FOLLOWING".into(),
                WindowBound::CurrentRow => "CURRENT ROW".into(),
                WindowBound::Preceding(value) => format!("{} PRECEDING", offset(value)?),
                WindowBound::Following(value) => format!("{} FOLLOWING", offset(value)?),
            })
        };
        Ok(format!(
            "{units} BETWEEN {} AND {}{exclusion}",
            bound(frame.start)?,
            bound(frame.end)?
        ))
    }
}
