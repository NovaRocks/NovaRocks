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

//! Regression uses the independent variable for both denominators. Keep
//! the covariance and the X moment in the update order of Trino 484.

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Regression {
    pub mean_x: f64,
    pub mean_y: f64,
    pub c2: f64,
    pub m2_x: f64,
}

impl Regression {
    pub fn update(&mut self, previous: i64, y: f64, x: f64) {
        let n = (previous + 1) as f64;
        let dx = x - self.mean_x;
        self.mean_x += dx / n;
        self.mean_y += (y - self.mean_y) / n;
        self.c2 += dx * (y - self.mean_y);
        self.m2_x += dx * (x - self.mean_x);
    }

    pub fn merge(&mut self, other: Self, left: i64, right: i64) {
        let n = (left + right) as f64;
        let (a, b) = (left as f64, right as f64);
        let dx = other.mean_x - self.mean_x;
        let dy = other.mean_y - self.mean_y;
        self.m2_x = self.m2_x + other.m2_x + a * b * (dx * dx) / n;
        self.c2 = self.c2 + other.c2 + dx * dy * a * b / n;
        self.mean_x += dx * b / n;
        self.mean_y += dy * b / n;
    }

    pub fn slope(self) -> Option<f64> {
        let result = self.c2 / self.m2_x;
        result.is_finite().then_some(result)
    }

    pub fn intercept(self) -> Option<f64> {
        let result = self.mean_y - (self.c2 / self.m2_x) * self.mean_x;
        result.is_finite().then_some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fit(pairs: &[(f64, f64)]) -> Regression {
        let mut state = Regression::default();
        for (i, &(y, x)) in pairs.iter().enumerate() {
            state.update(i as i64, y, x);
        }
        state
    }

    #[test]
    fn regression_combines_unequal_groups_and_preserves_argument_order() {
        let pairs = [(5., 1.), (7., 2.), (9., 3.), (11., 4.)];
        for cut in 1..pairs.len() {
            let mut line = fit(&pairs[..cut]);
            line.merge(fit(&pairs[cut..]), cut as i64, (pairs.len() - cut) as i64);
            assert_eq!(line.slope(), Some(2.0));
            assert_eq!(line.intercept(), Some(3.0));
        }
        let swapped = fit(&[(1., 5.), (2., 7.)]);
        assert_eq!(
            (swapped.slope(), swapped.intercept()),
            (Some(0.5), Some(-1.5))
        );
    }

    #[test]
    fn constant_and_nonfinite_inputs() {
        for line in [
            fit(&[]),
            fit(&[(1., 2.)]),
            fit(&[(1., 2.), (3., 2.)]),
            fit(&[(1., 2.), (f64::INFINITY, 1.)]),
        ] {
            assert_eq!((line.slope(), line.intercept()), (None, None));
        }
        let line = fit(&[(7., 1.), (7., 2.)]);
        assert_eq!((line.slope(), line.intercept()), (Some(0.), Some(7.)));
    }

    #[test]
    fn slope_checks_double_before_narrowing_and_intercept_uses_double() {
        let line = fit(&[(0.0, 0.0), (1e30f32 as f64, 1e-20f32 as f64)]);
        assert_eq!(line.slope().unwrap() as f32, f32::INFINITY);
        assert_eq!(line.intercept(), Some(0.0));
    }

    #[test]
    fn reversing_a_suffix_can_erase_a_nonzero_denominator() {
        let a = 9007199254740992.0;
        let b = a + 2.0;
        assert_eq!(fit(&[(a, a), (b, b)]).slope(), Some(1.0));
        assert_eq!(fit(&[(b, b), (a, a)]).slope(), None);
    }
}
