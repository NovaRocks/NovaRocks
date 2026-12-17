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

//! Binary64 samples evaluated independently with mpmath at 100 and 180
//! digits. The Trino formula rounds 2*p-1 before evaluating inverse erf.
use super::support::*;
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionIntrinsicRowError, FunctionValueType,
    KernelFailure, Selection,
    authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    testkit::{
        CallBinding, CallCase, CallbackControl,
        scalar::{
            ExpectedRow::{self, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use std::sync::Arc;

const TINY: f64 = 6.931471805599453e-201;
const SHAPES: &str = "a, b must be > 0";
const INTERIOR: &str = "a, b must be finite for interior values";
const DEGREES: &str = "degrees of freedom must be greater than or equal to 1";
fn invalid(message: &'static str) -> ExpectedRow<'static> {
    error(
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    )
}

fn doubles<const N: usize>(values: [f64; N]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}
fn fixed(value: f64) -> ArrayRef {
    doubles([value; 6])
}
fn number(array: &dyn Array, row: usize) -> f64 {
    array
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(row)
}

#[derive(Clone, Copy)]
enum Rule {
    Exact,
    Cdf,
    Quantile,
    Normal,
    InverseNormal,
    Density,
    Wilson,
}
impl Rule {
    fn matches(self, x: f64, y: f64) -> bool {
        if y.is_nan() {
            return x.is_nan();
        }
        if !x.is_finite()
            || !y.is_finite()
            || y == 0.
            || y == 1.
            || y == 0.5
            || matches!(self, Self::Exact)
        {
            return x.to_bits() == y.to_bits();
        }
        // Cephes incbet reports peak relative error 1.5e-13 for shapes up
        // to 85. Allow the rounded t argument too. Exact tails stay exact.
        let relative = (x / y - 1.).abs();
        match self {
            Self::Cdf => (0.0..=1.0).contains(&x) && relative <= 2e-13,
            Self::Quantile if y == TINY => x > 0. && relative <= 8. * f64::EPSILON,
            Self::Quantile => (0.0..=1.0).contains(&x) && (x - y).abs() <= 1e-9,
            Self::Normal if y < 0.01 => relative <= 1e-13,
            Self::Normal => x.to_bits().abs_diff(y.to_bits()) <= 16,
            Self::InverseNormal | Self::Wilson => relative <= 32. * f64::EPSILON,
            Self::Density => x >= 0. && relative <= 128. * f64::EPSILON,
            Self::Exact => unreachable!(),
        }
    }
}

fn exercise(
    name: &str,
    arrays: &[ArrayRef],
    expected: [f64; 6],
    rows: [ExpectedRow<'_>; 6],
    rule: Rule,
) {
    let args = arguments(arrays);
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
    let runtime = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let output = FunctionValueType::new(
        DataType::Float64,
        arrays.iter().any(|a| a.null_count() != 0),
    );
    let values = doubles(expected);
    let mut case = ScalarCase::new(call, 6, &runtime, &output, Some(&values), &rows);
    case.primary_selection = Some(&[1, 3, 5]);
    case.additional_selection = Some(&[1, 5]);
    case.broadcast_sources = &[(0, 1), (1, 1)];
    macro_rules! compare {
        ($method:expr) => {
            |a, i, b, j| $method.matches(number(a, i), number(b, j))
        };
    }
    case.compare_values = Some(match rule {
        Rule::Exact => compare!(Rule::Exact),
        Rule::Cdf => compare!(Rule::Cdf),
        Rule::Quantile => compare!(Rule::Quantile),
        Rule::Normal => compare!(Rule::Normal),
        Rule::InverseNormal => compare!(Rule::InverseNormal),
        Rule::Density => compare!(Rule::Density),
        Rule::Wilson => compare!(Rule::Wilson),
    });
    let report = check_scalar(&case).unwrap();
    assert_eq!(
        report.pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::MayRaise
    );
}

#[test]
fn beta_checks_range_then_shape_and_only_rejects_infinite_shapes_in_the_interior() {
    for (name, range) in [
        ("beta_cdf", "value must be between 0 and 1"),
        ("inverse_beta_cdf", "p must be between 0 and 1"),
    ] {
        for (a, b) in [
            (f64::INFINITY, 1.),
            (1., f64::INFINITY),
            (f64::INFINITY, f64::INFINITY),
        ] {
            exercise(
                name,
                &[
                    fixed(a),
                    fixed(b),
                    doubles([-1., 0., f64::NAN, 0.5, 2., 1.]),
                ],
                [0., 0., 0., 0., 0., 1.],
                [
                    invalid(range),
                    Value,
                    invalid(range),
                    invalid(INTERIOR),
                    invalid(range),
                    Value,
                ],
                Rule::Exact,
            );
        }
        exercise(
            name,
            &[
                doubles([0., 0., 1., f64::NAN, 1., 1.]),
                doubles([1., 1., 0., 1., -f64::INFINITY, f64::NAN]),
                doubles([-1., 0., 1., 0.5, 0., 1.]),
            ],
            [0.; 6],
            [
                invalid(range),
                invalid(SHAPES),
                invalid(SHAPES),
                invalid(SHAPES),
                invalid(SHAPES),
                invalid(SHAPES),
            ],
            Rule::Exact,
        );
    }
}

#[test]
fn beta_probabilities_and_nonzero_extreme_quantiles() {
    assert!(!Rule::Quantile.matches(0., TINY));
    for (name, a, b, y, rule) in [
        ("beta_cdf", 1e200, 1., 0., Rule::Exact),
        ("beta_cdf", 1e20, 1e20, 0.5, Rule::Exact),
        ("inverse_beta_cdf", 1., 1e200, TINY, Rule::Quantile),
        ("inverse_beta_cdf", 3., 3., 0.5, Rule::Exact),
    ] {
        exercise(
            name,
            &[fixed(a), fixed(b), doubles([0., 0., 1., 0.5, 0., 1.])],
            [0., 0., 1., y, 0., 1.],
            [const { Value }; 6],
            rule,
        );
    }
    exercise(
        "beta_cdf",
        &[
            fixed(f64::MAX),
            fixed(f64::MAX),
            doubles([0., 0.25, 0.5, 0.75, 0.99, 1.]),
        ],
        [0., 0., 0.5, 1., 1., 1.],
        [const { Value }; 6],
        Rule::Exact,
    );
    for (name, samples, rule) in [
        (
            "beta_cdf",
            [0.21764809997679951, 0.9972502881611551, 0.9997536387044249],
            Rule::Cdf,
        ),
        (
            "inverse_beta_cdf",
            [0.3469675485440616, 0.6993414408499424, 0.7600272463100268],
            Rule::Quantile,
        ),
    ] {
        exercise(
            name,
            &[fixed(3.), fixed(3.6), doubles([0., 0.3, 0.9, 0.95, 1., 1.])],
            [0., samples[0], samples[1], samples[2], 1., 1.],
            [const { Value }; 6],
            rule,
        );
    }
}

#[test]
fn normal_rounding_and_invalid_probability_precede_scale() {
    exercise(
        "normal_cdf",
        &[
            fixed(0.),
            fixed(1.),
            doubles([-10., -3., 0., 1.96, f64::INFINITY, f64::NAN]),
        ],
        [
            0.,
            0.0013498980316300946,
            0.5,
            0.9750021048517795,
            1.,
            f64::NAN,
        ],
        [const { Value }; 6],
        Rule::Normal,
    );
    let p = "p must be strictly between 0 and 1";
    exercise(
        "inverse_normal_cdf",
        &[
            fixed(0.),
            doubles([0., 1., 1., 0., 1., 1.]),
            doubles([0., 2f64.powi(-55), 0.3, 0.5, 0.9, 1.]),
        ],
        [
            0.,
            -f64::INFINITY,
            -0.5244005127080408,
            0.,
            1.2815515655446006,
            0.,
        ],
        [
            invalid(p),
            Value,
            Value,
            invalid("sd must be > 0"),
            Value,
            invalid(p),
        ],
        Rule::InverseNormal,
    );
    let nullable = Arc::new(Float64Array::from(vec![
        None,
        Some(0.),
        Some(f64::INFINITY),
        Some(0.),
        Some(0.),
        None,
    ]));
    exercise(
        "normal_cdf",
        &[
            nullable,
            doubles([0., 0., 1., f64::NAN, f64::INFINITY, 1.]),
            fixed(0.),
        ],
        [0., 0., 0., 0., 0.5, 0.5],
        [
            SqlNull,
            invalid("standardDeviation must be > 0"),
            Value,
            invalid("standardDeviation must be > 0"),
            Value,
            SqlNull,
        ],
        Rule::Exact,
    );
}

#[test]
fn student_checks_degrees_before_zero_and_retains_nan_as_a_value() {
    exercise(
        "t_cdf",
        &[
            doubles([0., 0., 1., 1e100, 1., 0.]),
            doubles([0., 1e200, 0.5, 1e200, f64::INFINITY, 1e200]),
        ],
        [0., 0.5, f64::NAN, 1., f64::NAN, 0.5],
        [
            invalid(DEGREES),
            Value,
            invalid(DEGREES),
            Value,
            Value,
            Value,
        ],
        Rule::Exact,
    );
    let args = [
        doubles([8., 1., -1.98, 60., 100., -100.]),
        doubles([3., 10., 2., 1., 10., 10.]),
    ];
    exercise(
        "t_cdf",
        &args,
        [
            0.9979617112061072,
            0.8295534338489701,
            0.09312625192178946,
            0.9946953263673767,
            0.9999999999999999,
            1.224844777709915e-16,
        ],
        [const { Value }; 6],
        Rule::Cdf,
    );
    exercise(
        "t_pdf",
        &args,
        [
            0.0007369065209469263,
            0.23036198922913864,
            0.06941821226899945,
            8.839485870141368e-05,
            1.2237231116339589e-17,
            1.2237231116339589e-17,
        ],
        [const { Value }; 6],
        Rule::Density,
    );
    exercise(
        "t_pdf",
        &[
            doubles([0., f64::INFINITY, -f64::INFINITY, f64::NAN, 1., 1.]),
            doubles([0., 1., 0.5, 1., f64::NAN, f64::INFINITY]),
        ],
        [0., 0., 0., f64::NAN, f64::NAN, f64::NAN],
        [
            invalid(DEGREES),
            Value,
            invalid(DEGREES),
            Value,
            Value,
            Value,
        ],
        Rule::Exact,
    );
}

#[test]
fn wilson_bounds_keep_operation_order_and_domain_checks() {
    for (name, lower, mid, upper) in [
        ("wilson_interval_lower", 0., 0.1500357088201715, 0.5),
        ("wilson_interval_upper", 0.5, 0.8499642911798285, 1.),
    ] {
        exercise(
            name,
            &[
                Arc::new(Int64Array::from(vec![0, 2, 4, 2, 2, 2])),
                Arc::new(Int64Array::from(vec![4; 6])),
                doubles([2., 1.96, 2., 0., f64::INFINITY, f64::NAN]),
            ],
            [lower, mid, upper, 0.5, f64::NAN, 0.],
            [
                Value,
                Value,
                Value,
                Value,
                Value,
                invalid("z-score must not be negative"),
            ],
            Rule::Wilson,
        );
        exercise(
            name,
            &[
                Arc::new(Int64Array::from(vec![-1, 0, 5, 1, 2, 2])),
                Arc::new(Int64Array::from(vec![0, 0, 4, 4, 4, 4])),
                doubles([-1., -1., -1., -1., 0., 0.]),
            ],
            [0., 0., 0., 0., 0.5, 0.5],
            [
                invalid("number of successes must not be negative"),
                invalid("number of trials must be positive"),
                invalid("number of successes must not be larger than number of trials"),
                invalid("z-score must not be negative"),
                Value,
                Value,
            ],
            Rule::Exact,
        );
    }
}

#[test]
fn inverse_beta_checks_control_during_the_solve() {
    let arrays = [fixed(3.), fixed(3.6), fixed(0.3)];
    let args = arguments(&arrays);
    let runtime = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let run = |name, control: &CallbackControl| {
        let mut kernel = prepare(name, &args);
        kernel
            .evaluate(Selection::try_sparse(6, &[1]).unwrap(), &runtime, control)
            .map(|_| ())
    };
    let direct = CallbackControl::new(KernelFailure::Cancelled, usize::MAX);
    run("beta_cdf", &direct).unwrap();
    let cancel = CallbackControl::new(KernelFailure::Cancelled, direct.trace().len() + 2);
    assert!(matches!(
        run("inverse_beta_cdf", &cancel),
        Err(KernelFailure::Cancelled)
    ));
}
