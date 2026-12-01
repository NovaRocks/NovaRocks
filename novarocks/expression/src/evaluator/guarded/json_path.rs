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
use novarocks_constant_contract::ConstantReference;
use novarocks_function_contract::json_path::{
    JsonPathCall, JsonPathExistsError, JsonPathInputFormat, JsonPathPolicy, JsonPathQueryBehavior,
    JsonPathValueBehavior,
};
use novarocks_function_contract::kernel_failure::{
    JSON_INPUT_CONVERSION_ERROR, JSON_OUTPUT_CONVERSION_ERROR, JSON_VALUE_RESULT_ERROR,
    PATH_EVALUATION_ERROR,
};
use novarocks_functions::DataFailureReason;
use novarocks_functions::json_path::{
    JsonPathOutputHost, PathBuffer, PathDataError, PathEvaluationError, PathInput, PathItem,
    PathOutputError, PathScalarResult, PreparedJsonPath, materialize_path_results,
    prepare_path_input, serialize_path_empty, serialize_path_query,
};
use novarocks_functions::json_value::{JsonError, JsonWork, Node};
use novarocks_functions::opaque_memory::OpaqueRetainedCharge;

type ResultCell = PathScalarResult<OpaqueReservation>;

struct RowWork<'a, 'b, 'scope, R> {
    core: &'a mut Work<'b, 'scope, R>,
    charge: &'a OpaqueRetainedCharge,
    host: &'a Arc<dyn AggregateStateAllocator>,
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
    Clause(novarocks_failure_contract::FailureReason, &'static str),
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

pub(super) struct JsonPathEvaluation {
    waiting: Option<WaitingFor>,
    ordinal: usize,
    results: Vec<ResultCell>,
    _results_hold: OpaqueReservation,
    mapped: Option<mapped::MappedValues>,
    default_cells: Vec<Option<(usize, usize)>>,
    continuations: Vec<input_source::ArrayContinuation>,
    _default_hold: OpaqueReservation,
    errors: Vec<RowDataError>,
    error_charge: OpaqueRetainedCharge,
    diagnostic_bytes: usize,
    charge: OpaqueRetainedCharge,
    output_host: Arc<dyn AggregateStateAllocator>,
    output_construction: Option<Arc<JsonPathOutputHost>>,
    original: Arc<dyn AggregateStateAllocator>,
}

enum WaitingFor {
    Input(RowInputs),
    Default(usize),
}

struct RowInputs {
    originals: Vec<InputCell>,
    _input_hold: OpaqueReservation,
    soft_failure: bool,
}

impl JsonPathEvaluation {
    pub(super) fn begin<R>(
        prepared: &PreparedJsonPath<ConstantReference>,
        row_count: usize,
        original: &Arc<dyn AggregateStateAllocator>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<Self, ExprEvaluationFailure<R>> {
        let path = prepared.path();
        let target = &path.parts().result_type;
        work.flush()?;
        let host = match work.scalar_host.as_deref() {
            Some(host) => host.json_path_allocator(original)?,
            None => Arc::clone(original),
        };
        let charge = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
        let output_construction = (!Arc::ptr_eq(&host, original))
            .then(|| JsonPathOutputHost::try_new(original, &host))
            .transpose()?;
        let output_host: Arc<dyn AggregateStateAllocator> = match &output_construction {
            Some(owner) => owner.clone(),
            None => Arc::clone(original),
        };
        let mut work = RowWork {
            core: work,
            charge: &charge,
            host: &output_host,
        };
        let results_hold = work.reserve(mapped::bytes::<ResultCell>(row_count)?)?;
        let results = mapped::buffer(row_count)?;
        let has_defaults = path.control().has_empty_default() || path.control().has_error_default();
        let source_cap = row_count
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mapped = has_defaults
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
        let default_hold = work.reserve(
            mapped::bytes::<Option<(usize, usize)>>(default_rows)?
                .checked_add(mapped::bytes::<input_source::ArrayContinuation>(
                    default_rows,
                )?)
                .ok_or(KernelFailure::ResourceExhausted)?,
        )?;
        let default_cells = mapped::buffer(default_rows)?;
        let continuations = mapped::buffer(default_rows)?;
        let error_charge = OpaqueRetainedCharge::try_new(host)?;
        Ok(Self {
            waiting: None,
            ordinal: 0,
            results,
            _results_hold: results_hold,
            mapped,
            default_cells,
            continuations,
            _default_hold: default_hold,
            errors: Vec::new(),
            error_charge,
            diagnostic_bytes: 0,
            charge,
            output_host,
            output_construction,
            original: Arc::clone(original),
        })
    }

    pub(super) fn advance<R>(
        mut self,
        prepared: &PreparedJsonPath<ConstantReference>,
        arguments: &[ExpressionUseId],
        rows: &[usize],
        mut child: Option<OwnedValue>,
        work: &mut Work<'_, '_, R>,
    ) -> Result<EvaluationProgress<Self>, ExprEvaluationFailure<R>> {
        let path = prepared.path();
        while let Some(&row) = rows.get(self.ordinal) {
            let ordinal = self.ordinal;
            let mut row_work = RowWork {
                core: work,
                charge: &self.charge,
                host: &self.output_host,
            };
            let mut alias = None;
            let mut default_value = None;
            let decision = match self.waiting.take() {
                None => {
                    if child.is_some() {
                        return Err(internal("unexpected SQL/JSON input result").into());
                    }
                    row_work.step()?;
                    let inputs = RowInputs::new(path.parts().inputs.len(), &mut row_work)?;
                    if path.parts().inputs.is_empty() {
                        inputs.evaluate(prepared, ordinal, row, &mut row_work)?
                    } else {
                        let argument = input_argument(arguments, 0)?;
                        return Ok(self.select(WaitingFor::Input(inputs), argument, row));
                    }
                }
                Some(WaitingFor::Input(mut inputs)) => {
                    let value = child.take().ok_or_else(|| {
                        internal("SQL/JSON path did not receive its selected input")
                    })?;
                    if let Some(decision) =
                        inputs.accept(path, ordinal, row, value, &mut row_work)?
                    {
                        decision
                    } else {
                        let position = inputs.originals.len();
                        if position == path.parts().inputs.len() {
                            inputs.evaluate(prepared, ordinal, row, &mut row_work)?
                        } else {
                            let argument = input_argument(arguments, position)?;
                            return Ok(self.select(WaitingFor::Input(inputs), argument, row));
                        }
                    }
                }
                Some(WaitingFor::Default(arg)) => {
                    let value = child.take().ok_or_else(|| {
                        internal("SQL/JSON path did not receive its selected default")
                    })?;
                    let decision = match value.selected_cell(0, row)? {
                        Cell::Null => Decision::Value(ResultCell::Null),
                        Cell::Error(error) => {
                            let error = error.with_selected_ordinal(ordinal);
                            if path.control().has_empty_default()
                                && arg == path.control().inputs() as usize
                                && try_catches(&error)
                                && let JsonPathPolicy::Value { on_error, .. } = path.parts().policy
                            {
                                match on_error {
                                    JsonPathValueBehavior::Null => {
                                        Decision::Value(ResultCell::Null)
                                    }
                                    JsonPathValueBehavior::Error => Decision::Error(error),
                                    JsonPathValueBehavior::Default => {
                                        Decision::Default { ordinal: arg + 1 }
                                    }
                                }
                            } else {
                                Decision::Error(error)
                            }
                        }
                        Cell::Value(array, offset) => {
                            let source = self
                                .mapped
                                .as_mut()
                                .ok_or_else(|| internal("unexpected JSON_VALUE default"))?
                                .push_source(Arc::clone(array))?;
                            if let Some(owner) = value.continuation() {
                                self.continuations.push(owner);
                            }
                            alias = Some((source, offset));
                            Decision::Value(ResultCell::Null)
                        }
                    };
                    // The original child remains live while its row error
                    // joins the parent's journal.
                    default_value = Some(value);
                    decision
                }
            };
            let result = match decision {
                Decision::Value(output) => output,
                Decision::Error(error) => {
                    push_error(
                        &mut self.errors,
                        &mut self.error_charge,
                        &mut self.diagnostic_bytes,
                        error,
                        &mut row_work,
                    )?;
                    ResultCell::Null
                }
                Decision::Default { ordinal: arg } => {
                    let argument = *arguments
                        .get(arg)
                        .ok_or_else(|| internal("SQL/JSON path is missing the selected default"))?;
                    return Ok(self.select(WaitingFor::Default(arg), argument, row));
                }
            };
            drop(default_value);
            self.results.push(result);
            if self.mapped.is_some() {
                self.default_cells.push(alias);
            }
            self.ordinal += 1;
        }
        if child.is_some() || self.waiting.is_some() {
            return Err(internal("SQL/JSON path resumed outside its selected rows").into());
        }
        self.finish(prepared, rows.len(), work)
            .map(EvaluationProgress::Complete)
    }

    fn select(
        mut self,
        waiting: WaitingFor,
        argument: ExpressionUseId,
        row: usize,
    ) -> EvaluationProgress<Self> {
        self.waiting = Some(waiting);
        EvaluationProgress::Select {
            state: self,
            argument,
            row,
        }
    }

    fn finish<R>(
        self,
        prepared: &PreparedJsonPath<ConstantReference>,
        row_count: usize,
        work: &mut Work<'_, '_, R>,
    ) -> Result<OwnedValue, ExprEvaluationFailure<R>> {
        let target = &prepared.path().parts().result_type;
        let mut work = RowWork {
            core: work,
            charge: &self.charge,
            host: &self.output_host,
        };
        work.core.flush()?;
        let output =
            materialize_path_results(target, self.results, &self.output_host, work.core.control)?;
        work.core.flush()?;
        let _compact = if self.errors.len() == self.errors.capacity() {
            None
        } else {
            Some(work.reserve(mapped::bytes::<RowDataError>(self.errors.len())?)?)
        };
        let errors = self.errors.into_boxed_slice();
        let value = if let Some(mut mapped) = self.mapped
            && self.default_cells.iter().any(Option::is_some)
        {
            let source = mapped.push_source(output)?;
            for (ordinal, cell) in self.default_cells.into_iter().enumerate() {
                work.step()?;
                mapped.push(cell.or(Some((source, ordinal))))?;
            }
            // Merging selected defaults still needs the construction
            // reservation. Downstream copies use the original output host.
            let output = mapped.materialize(0..row_count, work.core)?;
            OwnedValue::Selected(output, errors).retaining_children(
                self.continuations,
                Some(&self.original),
                work.core.control,
            )?
        } else {
            OwnedValue::Selected(output, errors)
        };
        if let Some(construction) = self.output_construction {
            construction.finish_construction();
        }
        Ok(value)
    }
}

fn input_argument(
    arguments: &[ExpressionUseId],
    position: usize,
) -> Result<ExpressionUseId, KernelFailure> {
    arguments
        .get(position)
        .copied()
        .ok_or_else(|| internal("SQL/JSON path is missing its checked input"))
}

impl RowInputs {
    fn new<R>(count: usize, work: &mut RowWork<'_, '_, '_, R>) -> Result<Self, KernelFailure> {
        let input_hold = work.reserve(
            mapped::bytes::<InputCell>(count)?
                .checked_add(mapped::bytes::<Option<PathItem<'_>>>(count)?)
                .ok_or(KernelFailure::ResourceExhausted)?,
        )?;
        Ok(Self {
            originals: mapped::buffer(count)?,
            _input_hold: input_hold,
            soft_failure: false,
        })
    }

    fn accept<R>(
        &mut self,
        path: &JsonPathCall<ConstantReference>,
        ordinal: usize,
        row: usize,
        value: OwnedValue,
        work: &mut RowWork<'_, '_, '_, R>,
    ) -> Result<Option<Decision>, KernelFailure> {
        let parts = path.parts();
        let position = self.originals.len();
        let input = parts
            .inputs
            .get(position)
            .ok_or_else(|| internal("SQL/JSON input exceeds the checked input shape"))?;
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
            }
        );
        let original = match value.selected_cell(0, row)? {
            Cell::Null if position == 0 => return Ok(Some(Decision::Value(ResultCell::Null))),
            Cell::Null => InputCell::Null,
            Cell::Error(error) => {
                return Ok(Some(Decision::Error(error.with_selected_ordinal(ordinal))));
            }
            Cell::Value(..) if input.format == JsonPathInputFormat::SqlValue => {
                InputCell::Original(value)
            }
            Cell::Value(array, index) => {
                match prepare_path_input(array.as_ref(), index, input, work) {
                    Ok(PathInput::Borrowed(_)) => InputCell::Original(value),
                    Ok(PathInput::Parsed(parsed)) => InputCell::Parsed(parsed),
                    Err(JsonError::InvalidText(_) | JsonError::Depth) if hard => {
                        return Ok(Some(INVALID_INPUT.result(ordinal, work)?));
                    }
                    Err(JsonError::InvalidText(_) | JsonError::Depth) => {
                        self.soft_failure = true;
                        InputCell::Null
                    }
                    Err(JsonError::Host(cause)) => return Err(cause),
                    Err(JsonError::Value(cause)) => return Err(KernelFailure::from_domain(cause)),
                }
            }
        };
        self.originals.push(original);
        Ok(None)
    }

    fn evaluate<R>(
        self,
        prepared: &PreparedJsonPath<ConstantReference>,
        ordinal: usize,
        row: usize,
        work: &mut RowWork<'_, '_, '_, R>,
    ) -> Result<Decision, KernelFailure> {
        let path = prepared.path();
        if self.soft_failure {
            return on_error(path, ordinal, INVALID_INPUT, work);
        }
        let mut inputs = mapped::buffer(self.originals.len())?;
        for (source, input) in self.originals.iter().zip(path.parts().inputs.iter()) {
            work.step()?;
            let item = match source {
                InputCell::Null if input.format == JsonPathInputFormat::SqlValue => {
                    Some(PathItem::Null)
                }
                InputCell::Null => None,
                InputCell::Parsed(bytes) => Some(PathItem::Native(
                    Node::from_root(bytes.as_bytes()).map_err(KernelFailure::from_domain)?,
                )),
                InputCell::Original(value) => {
                    let Cell::Value(array, offset) = value.selected_cell(0, row)? else {
                        return Err(internal("SQL/JSON path lost its borrowed input"));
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
                        return Err(internal("SQL/JSON path lost its borrowed carrier"));
                    };
                    Some(item)
                }
            };
            inputs.push(item);
        }
        evaluate(prepared, &inputs, ordinal, work)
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
    output: novarocks_function_contract::json_path::JsonPathOutput,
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
