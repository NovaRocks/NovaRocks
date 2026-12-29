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

use super::regexp::Cell;
use super::*;
use crate::evaluator::mapped;
use novarocks_constant_types::ConstantReference;
use novarocks_function_types::json_path::{
    JsonPathCall, JsonPathExistsError, JsonPathInputFormat, JsonPathItemsError, JsonPathPolicy,
    JsonPathQueryBehavior, JsonPathValueBehavior,
};
use novarocks_function_types::kernel_failure::{
    JSON_INPUT_CONVERSION_ERROR, JSON_OUTPUT_CONVERSION_ERROR, JSON_VALUE_RESULT_ERROR,
    PATH_EVALUATION_ERROR,
};
use novarocks_functions::DataFailureReason;
use novarocks_functions::json_path::{
    JsonPathOutputHost, PathBuffer, PathDataError, PathEvaluationError, PathInput, PathItem,
    PathItems, PathItemsError, PathOutputError, PathScalarResult, PreparedJsonPath,
    materialize_path_results, prepare_path_input, serialize_path_empty, serialize_path_query,
};
use novarocks_functions::json_value::{JsonError, JsonWork, Node};
use novarocks_functions::opaque_memory::OpaqueRetainedCharge;

type ResultCell = PathScalarResult<OpaqueReservation>;

struct RowWork<'a, 'b, 'scope, R> {
    core: &'a mut Work<'b, 'scope, R>,
    charge: &'a OpaqueRetainedCharge,
    host: &'a Arc<dyn AggregateStateAllocator>,
}

impl<R> novarocks_functions::json_value::JsonScalarWork for RowWork<'_, '_, '_, R> {
    fn advance(&mut self, mut bytes: usize) -> Result<(), KernelFailure> {
        let limit = novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK;
        while bytes >= (limit - self.core.pending) as usize {
            bytes -= (limit - self.core.pending) as usize;
            self.core.pending = limit;
            self.core.flush()?;
        }
        self.core.pending += bytes as u32;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), KernelFailure> {
        self.core.flush()
    }
}

impl<R> JsonWork for RowWork<'_, '_, '_, R> {
    type Reservation = OpaqueReservation;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.core.step()
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.core.flush()?;
        self.charge.reserve_operation(bytes)
    }

    fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
        Err(internal(
            "SQL/JSON path output must keep its reservation with its backing",
        ))
    }
}

enum InputCell {
    Null,
    Original(OwnedValue),
    Parsed(PathBuffer<OpaqueReservation>),
}

enum Decision {
    Value(ResultCell),
    Default { ordinal: usize },
    Error(RowDataError),
}

#[derive(Clone, Copy)]
enum DataError<'a> {
    Clause(novarocks_failure_types::FailureReason, &'static str),
    Path(PathDataError<'a>),
}

impl DataError<'_> {
    fn result<R>(
        self,
        ordinal: usize,
        work: &mut RowWork<'_, '_, '_, R>,
    ) -> Result<Decision, KernelFailure> {
        let error = match self {
            Self::Clause(reason, message) => RowDataError::with_static_reason(
                ordinal,
                DataFailureReason::Domain(reason),
                message,
            ),
            Self::Path(error) => {
                work.core.flush()?;
                RowDataError::with_observed_diagnostic(
                    ordinal,
                    DataFailureReason::Domain(PATH_EVALUATION_ERROR),
                    format_args!("path evaluation failed: {error}"),
                    Arc::clone(work.host),
                    work.core.control,
                )?
            }
        };
        Ok(Decision::Error(error))
    }
}

const INVALID_INPUT: DataError<'static> = DataError::Clause(
    JSON_INPUT_CONVERSION_ERROR,
    "malformed SQL/JSON input or path parameter",
);

impl TreeDriver<'_, '_> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn evaluate_json_path<R>(
        &mut self,
        prepared: &PreparedJsonPath<ConstantReference>,
        arguments: &[ExpressionUseId],
        frame: &Frame,
        rows: &Positions,
        lambda: Option<&LambdaFrame<'_>>,
        lexical: &LexicalFrames<'_>,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<OwnedValue, ExprEvaluationFailure<R>> {
        let path = prepared.path();
        let target = &path.parts().result_type;
        if rows.is_empty() {
            return Ok(complete_undemanded_leaf(target.data_type(), work)?);
        }
        let original = self
            .allocator
            .ok_or_else(|| invalid("SQL/JSON scalar path requires its original allocation host"))?;
        work.flush()?;
        let host = match work.scalar_host.as_deref() {
            Some(host) => host.json_path_allocator(original)?,
            None => Arc::clone(original),
        };
        let host = &host;
        let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
        let output_construction = (!Arc::ptr_eq(host, original))
            .then(|| JsonPathOutputHost::try_new(original, host))
            .transpose()?;
        let output_host: Arc<dyn AggregateStateAllocator> = match &output_construction {
            Some(owner) => owner.clone(),
            None => Arc::clone(original),
        };
        let row_count = rows.len();
        let mut work = RowWork {
            core: work,
            charge: &charge,
            host: &output_host,
        };
        let _results_hold = work.reserve(mapped::bytes::<ResultCell>(row_count)?)?;
        let mut results = mapped::buffer(row_count)?;
        let has_defaults = path.control().has_empty_default() || path.control().has_error_default();
        let source_cap = row_count
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mut mapped = has_defaults
            .then(|| {
                mapped::MappedValues::new(
                    target.data_type(),
                    source_cap,
                    row_count,
                    Some(&output_host),
                )
            })
            .transpose()?;
        let default_rows = if has_defaults { row_count } else { 0 };
        let _default_hold = work.reserve(
            mapped::bytes::<Option<(usize, usize)>>(default_rows)?
                .checked_add(mapped::bytes::<input_source::ArrayContinuation>(
                    default_rows,
                )?)
                .ok_or(KernelFailure::ResourceExhausted)?,
        )?;
        let mut default_cells = mapped::buffer(default_rows)?;
        let mut continuations = mapped::buffer(default_rows)?;
        let mut errors = Vec::new();
        let mut error_charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
        let mut diagnostic_bytes = 0usize;
        for (ordinal, row) in rows.iter().enumerate() {
            work.step()?;
            let mut decision = self.evaluate_json_path_row(
                prepared, arguments, frame, ordinal, row, lambda, lexical, instances, &mut work,
            )?;
            let mut alias = None;
            let result = loop {
                match decision {
                    Decision::Value(output) => break output,
                    Decision::Error(error) => {
                        push_error(
                            &mut errors,
                            &mut error_charge,
                            &mut diagnostic_bytes,
                            error,
                            &mut work,
                        )?;
                        break ResultCell::Null;
                    }
                    Decision::Default { ordinal: arg } => {
                        let child = *arguments.get(arg).ok_or_else(|| {
                            internal("SQL/JSON path is missing the selected default")
                        })?;
                        let value = self.selected_argument(
                            child,
                            frame,
                            row,
                            lambda,
                            Some(lexical),
                            instances,
                            work.core,
                        )?;
                        match value.selected_cell(0, row)? {
                            Cell::Null => {}
                            Cell::Error(error) => {
                                let error = error.with_selected_ordinal(ordinal);
                                if path.control().has_empty_default()
                                    && arg == path.control().inputs() as usize
                                    && try_catches(&error)
                                    && let JsonPathPolicy::Value { on_error, .. } =
                                        path.parts().policy
                                {
                                    decision = match on_error {
                                        JsonPathValueBehavior::Null => {
                                            Decision::Value(ResultCell::Null)
                                        }
                                        JsonPathValueBehavior::Error => Decision::Error(error),
                                        JsonPathValueBehavior::Default => {
                                            Decision::Default { ordinal: arg + 1 }
                                        }
                                    };
                                    continue;
                                }
                                push_error(
                                    &mut errors,
                                    &mut error_charge,
                                    &mut diagnostic_bytes,
                                    error,
                                    &mut work,
                                )?;
                            }
                            Cell::Value(array, offset) => {
                                let source = mapped
                                    .as_mut()
                                    .ok_or_else(|| internal("unexpected JSON_VALUE default"))?
                                    .push_source(Arc::clone(array))?;
                                if let Some(owner) = value.continuation() {
                                    continuations.push(owner);
                                }
                                alias = Some((source, offset));
                            }
                        }
                        break ResultCell::Null;
                    }
                }
            };
            results.push(result);
            if has_defaults {
                default_cells.push(alias);
            }
        }
        work.core.flush()?;
        let output = materialize_path_results(target, results, &output_host, work.core.control)?;
        work.core.flush()?;
        let _compact = if errors.len() == errors.capacity() {
            None
        } else {
            Some(work.reserve(mapped::bytes::<RowDataError>(errors.len())?)?)
        };
        let errors = errors.into_boxed_slice();
        let value = if let Some(mut mapped) = mapped
            && default_cells.iter().any(Option::is_some)
        {
            let source = mapped.push_source(output)?;
            for (ordinal, cell) in default_cells.into_iter().enumerate() {
                work.step()?;
                mapped.push(cell.or(Some((source, ordinal))))?;
            }
            // Merging selected defaults still needs the construction
            // reservation. Downstream copies use the original output host.
            let output = mapped.materialize(0..row_count, work.core)?;
            OwnedValue::Selected(output, errors).retaining_children(
                continuations,
                Some(original),
                work.core.control,
            )?
        } else {
            OwnedValue::Selected(output, errors)
        };
        if let Some(construction) = output_construction {
            construction.finish_construction();
        }
        Ok(value)
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_json_path_row<R>(
        &mut self,
        prepared: &PreparedJsonPath<ConstantReference>,
        arguments: &[ExpressionUseId],
        frame: &Frame,
        ordinal: usize,
        row: usize,
        lambda: Option<&LambdaFrame<'_>>,
        lexical: &LexicalFrames<'_>,
        instances: &mut BTreeMap<ExpressionUseId, scalar_invocation::CallInstance>,
        work: &mut RowWork<'_, '_, '_, R>,
    ) -> Result<Decision, ExprEvaluationFailure<R>> {
        let path = prepared.path();
        let parts = path.parts();
        let count = parts.inputs.len();
        let _input_hold = work.reserve(
            mapped::bytes::<InputCell>(count)?
                .checked_add(mapped::bytes::<Option<PathItem<'_>>>(count)?)
                .ok_or(KernelFailure::ResourceExhausted)?,
        )?;
        let mut originals = mapped::buffer(count)?;
        let hard = matches!(
            parts.policy,
            JsonPathPolicy::Exists {
                on_error: JsonPathExistsError::Error
            } | JsonPathPolicy::Value {
                on_error: JsonPathValueBehavior::Error,
                ..
            } | JsonPathPolicy::Query {
                on_error: JsonPathQueryBehavior::Error,
                ..
            } | JsonPathPolicy::Items {
                on_error: JsonPathItemsError::Error,
                ..
            }
        );
        let mut soft_failure = false;
        for (position, input) in parts.inputs.iter().enumerate() {
            let child = *arguments
                .get(position)
                .ok_or_else(|| internal("SQL/JSON path is missing its checked input"))?;
            let value = self.selected_argument(
                child,
                frame,
                row,
                lambda,
                Some(lexical),
                instances,
                work.core,
            )?;
            match value.selected_cell(0, row)? {
                Cell::Null if position == 0 => return Ok(Decision::Value(ResultCell::Null)),
                Cell::Null => originals.push(InputCell::Null),
                Cell::Error(error) => {
                    return Ok(Decision::Error(error.with_selected_ordinal(ordinal)));
                }
                Cell::Value(..) if input.format == JsonPathInputFormat::SqlValue => {
                    originals.push(InputCell::Original(value));
                }
                Cell::Value(array, index) => {
                    match prepare_path_input(array.as_ref(), index, input, work) {
                        Ok(PathInput::Borrowed(_)) => originals.push(InputCell::Original(value)),
                        Ok(PathInput::Parsed(parsed)) => originals.push(InputCell::Parsed(parsed)),
                        Err(JsonError::InvalidText(_) | JsonError::Depth) if hard => {
                            return Ok(INVALID_INPUT.result(ordinal, work)?);
                        }
                        Err(JsonError::InvalidText(_) | JsonError::Depth) => {
                            soft_failure = true;
                            originals.push(InputCell::Null);
                        }
                        Err(JsonError::Host(cause)) => return Err(cause.into()),
                        Err(JsonError::Value(cause)) => {
                            return Err(KernelFailure::from_domain(cause).into());
                        }
                    }
                }
            }
        }
        if soft_failure {
            return Ok(on_error(path, ordinal, INVALID_INPUT, work)?);
        }
        let mut inputs = mapped::buffer(count)?;
        for (source, input) in originals.iter().zip(parts.inputs.iter()) {
            work.step()?;
            let item = match source {
                InputCell::Null if input.format == JsonPathInputFormat::SqlValue => {
                    Some(PathItem::Null)
                }
                InputCell::Null => None,
                InputCell::Parsed(bytes) => Some(PathItem::JsonValue(
                    Node::from_root(bytes.as_bytes()).map_err(KernelFailure::from_domain)?,
                )),
                InputCell::Original(value) => {
                    let Cell::Value(array, offset) = value.selected_cell(0, row)? else {
                        return Err(internal("SQL/JSON path lost its borrowed input").into());
                    };
                    let item = prepare_path_input(array.as_ref(), offset, input, work).map_err(
                        |error| match error {
                            JsonError::Host(cause) => cause,
                            JsonError::Value(cause) => KernelFailure::from_domain(cause),
                            _ => internal(
                                "checked borrowed SQL/JSON value requested text conversion",
                            ),
                        },
                    )?;
                    let PathInput::Borrowed(item) = item else {
                        return Err(internal("SQL/JSON path lost its borrowed carrier").into());
                    };
                    Some(item)
                }
            };
            inputs.push(item);
        }
        Ok(evaluate(prepared, &inputs, ordinal, work)?)
    }
}

fn push_error(
    errors: &mut Vec<RowDataError>,
    charge: &mut OpaqueRetainedCharge,
    diagnostic_bytes: &mut usize,
    error: RowDataError,
    work: &mut impl JsonWork<Reservation = OpaqueReservation>,
) -> Result<(), KernelFailure> {
    let growing = errors.len() == errors.capacity();
    let capacity = if growing {
        errors
            .capacity()
            .checked_mul(2)
            .ok_or(KernelFailure::ResourceExhausted)?
            .max(1)
    } else {
        errors.capacity()
    };
    let bytes = error.message().len();
    let request = if growing {
        mapped::bytes::<RowDataError>(capacity)?
            .checked_add(bytes)
            .ok_or(KernelFailure::ResourceExhausted)?
    } else {
        bytes
    };
    let mut reservation = work.reserve(request)?;
    if growing {
        errors
            .try_reserve_exact(capacity - errors.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
    }
    errors.push(error);
    *diagnostic_bytes = diagnostic_bytes
        .checked_add(bytes)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let stock = mapped::bytes::<RowDataError>(errors.capacity())?
        .checked_add(*diagnostic_bytes)
        .ok_or(KernelFailure::ResourceExhausted)?;
    charge.reconcile_under_reservation(stock, &mut reservation)
}

fn evaluate<R>(
    prepared: &PreparedJsonPath<ConstantReference>,
    inputs: &[Option<PathItem<'_>>],
    ordinal: usize,
    work: &mut RowWork<'_, '_, '_, R>,
) -> Result<Decision, KernelFailure> {
    let path = prepared.path();
    if let JsonPathPolicy::Items { .. } = path.parts().policy {
        let items = prepared.evaluate_items(inputs, work, &mut |error, work| {
            let error = match error {
                PathItemsError::Path(error) => DataError::Path(error),
                PathItemsError::Output(message) => {
                    DataError::Clause(JSON_OUTPUT_CONVERSION_ERROR, message)
                }
            };
            error.result(ordinal, work)
        })?;
        return Ok(items.map_or_else(
            |refused| refused,
            |items| Decision::Value(ResultCell::Items(items)),
        ));
    }
    let result = match prepared.evaluate(inputs, work) {
        Ok(result) => result,
        Err(PathEvaluationError::Host(cause)) => return Err(cause),
        Err(PathEvaluationError::Data(error)) => {
            return on_error(path, ordinal, DataError::Path(error), work);
        }
    };
    match &path.parts().policy {
        JsonPathPolicy::Exists { .. } => Ok(Decision::Value(ResultCell::Bool(
            !result.items().is_empty(),
        ))),
        JsonPathPolicy::Value { on_empty, .. } => {
            let [item] = result.items() else {
                if result.items().is_empty() {
                    return value_behavior(
                        *on_empty,
                        path.control().inputs() as usize,
                        ordinal,
                        DataError::Clause(JSON_VALUE_RESULT_ERROR, "JSON path found no items"),
                        work,
                    );
                }
                return on_error(
                    path,
                    ordinal,
                    DataError::Clause(JSON_VALUE_RESULT_ERROR, "JSON path found multiple items"),
                    work,
                );
            };
            let control = work.core.control;
            match prepared.convert_value(item, control, work) {
                Ok(result) => Ok(Decision::Value(result)),
                Err(PathOutputError::Data(message)) => on_error(
                    path,
                    ordinal,
                    DataError::Clause(JSON_VALUE_RESULT_ERROR, message),
                    work,
                ),
                Err(PathOutputError::Host(cause)) => Err(cause),
            }
        }
        JsonPathPolicy::Query {
            on_empty,
            wrapper,
            output,
            ..
        } => {
            if result.items().is_empty() {
                return query_behavior(
                    *on_empty,
                    *output,
                    ordinal,
                    DataError::Clause(JSON_OUTPUT_CONVERSION_ERROR, "JSON path found no items"),
                    work,
                );
            }
            match serialize_path_query(&result, *wrapper, *output, work) {
                Ok(result) => Ok(Decision::Value(ResultCell::Text(result))),
                Err(PathOutputError::Data(message)) => on_error(
                    path,
                    ordinal,
                    DataError::Clause(JSON_OUTPUT_CONVERSION_ERROR, message),
                    work,
                ),
                Err(PathOutputError::Host(cause)) => Err(cause),
            }
        }
        JsonPathPolicy::Items { .. } => Err(internal("SQL/JSON items were already evaluated")),
    }
}

fn on_error<R>(
    path: &JsonPathCall<ConstantReference>,
    ordinal: usize,
    error: DataError<'_>,
    work: &mut RowWork<'_, '_, '_, R>,
) -> Result<Decision, KernelFailure> {
    Ok(match path.parts().policy {
        JsonPathPolicy::Exists { on_error } => match on_error {
            JsonPathExistsError::False => Decision::Value(ResultCell::Bool(false)),
            JsonPathExistsError::True => Decision::Value(ResultCell::Bool(true)),
            JsonPathExistsError::Unknown => Decision::Value(ResultCell::Null),
            JsonPathExistsError::Error => error.result(ordinal, work)?,
        },
        JsonPathPolicy::Value { on_error, .. } => value_behavior(
            on_error,
            path.control().inputs() as usize + usize::from(path.control().has_empty_default()),
            ordinal,
            error,
            work,
        )?,
        JsonPathPolicy::Query {
            on_error, output, ..
        } => {
            return query_behavior(on_error, output, ordinal, error, work);
        }
        JsonPathPolicy::Items { on_error, .. } => match on_error {
            JsonPathItemsError::Empty => Decision::Value(ResultCell::Items(PathItems::empty())),
            JsonPathItemsError::Error => error.result(ordinal, work)?,
        },
    })
}

fn value_behavior<R>(
    behavior: JsonPathValueBehavior,
    argument: usize,
    ordinal: usize,
    error: DataError<'_>,
    work: &mut RowWork<'_, '_, '_, R>,
) -> Result<Decision, KernelFailure> {
    Ok(match behavior {
        JsonPathValueBehavior::Null => Decision::Value(ResultCell::Null),
        JsonPathValueBehavior::Error => error.result(ordinal, work)?,
        JsonPathValueBehavior::Default => Decision::Default { ordinal: argument },
    })
}

fn query_behavior<R>(
    behavior: JsonPathQueryBehavior,
    output: novarocks_function_types::json_path::JsonPathOutput,
    ordinal: usize,
    error: DataError<'_>,
    work: &mut RowWork<'_, '_, '_, R>,
) -> Result<Decision, KernelFailure> {
    Ok(match behavior {
        JsonPathQueryBehavior::Null => Decision::Value(ResultCell::Null),
        JsonPathQueryBehavior::Error => error.result(ordinal, work)?,
        JsonPathQueryBehavior::EmptyArray | JsonPathQueryBehavior::EmptyObject => {
            match serialize_path_empty(behavior == JsonPathQueryBehavior::EmptyObject, output, work)
            {
                Ok(result) => Decision::Value(ResultCell::Text(result)),
                Err(PathOutputError::Host(cause)) => return Err(cause),
                Err(PathOutputError::Data(message)) => return Err(internal(message)),
            }
        }
    })
}
