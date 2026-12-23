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

//! Trino 484 CentralMomentsState. The update order is observable even for
//! finite inputs. In particular, keep the old lower moments until M4 is done.

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Moments {
    pub mean: f64,
    pub m2: f64,
    pub m3: f64,
    pub m4: f64,
}

impl Moments {
    pub fn update(&mut self, previous: i64, value: f64) {
        let n = (previous + 1) as f64;
        let delta = value - self.mean;
        let step = delta / n;
        let square = step * step;
        let dm2 = delta * step * previous as f64;
        self.m4 = self.m4 + dm2 * square * (n * n - 3.0 * n + 3.0) + 6.0 * square * self.m2
            - 4.0 * step * self.m3;
        self.m3 = self.m3 + dm2 * step * (n - 2.0) - 3.0 * step * self.m2;
        self.m2 += dm2;
        self.mean += step;
    }

    pub fn merge(&mut self, other: Self, left: i64, right: i64) {
        let n = (left + right) as f64;
        let (a, b) = (left as f64, right as f64);
        let delta = other.mean - self.mean;
        let d2 = delta * delta;
        let d3 = delta * d2;
        let d4 = d2 * d2;
        self.m4 = self.m4
            + other.m4
            + d4 * a * b * (a * a - a * b + b * b) / (n * n * n)
            + 6.0 * d2 * (a * a * other.m2 + b * b * self.m2) / (n * n)
            + 4.0 * delta * (a * other.m3 - b * self.m3) / n;
        self.m3 = self.m3
            + other.m3
            + d3 * a * b * (a - b) / (n * n)
            + 3.0 * delta * (a * other.m2 - b * self.m2) / n;
        self.m2 = self.m2 + other.m2 + d2 * a * b / n;
        self.mean = (a * self.mean + b * other.mean) / n;
    }

    pub fn skewness(self, count: i64) -> Option<f64> {
        (count >= 3).then(|| (count as f64).sqrt() * self.m3 / self.m2.powf(1.5))
    }

    pub fn kurtosis(self, count: i64) -> Option<f64> {
        (count >= 4).then(|| {
            let n = count as f64;
            let denominator = (n - 2.0) * (n - 3.0);
            // Multiplying the numerator by M4 before dividing can overflow.
            let factor = (n - 1.0) * n * (n + 1.0) / denominator;
            factor * self.m4 / (self.m2 * self.m2) - 3.0 * ((n - 1.0) * (n - 1.0)) / denominator
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct LogSum(pub f64);
impl LogSum {
    pub fn update(&mut self, value: f64) {
        self.0 += value.ln();
    }
    pub fn mean(self, count: i64) -> Option<f64> {
        (count != 0).then(|| (self.0 / count as f64).exp())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn moments(values: &[f64]) -> Moments {
        let mut state = Moments::default();
        for (previous, &value) in values.iter().enumerate() {
            state.update(previous as i64, value);
        }
        state
    }

    #[test]
    fn thresholds_and_constant_samples() {
        for count in 0..=4 {
            let state = moments(&[2.0; 4][..count as usize]);
            assert_eq!(
                state.skewness(count).map(f64::is_nan),
                (count >= 3).then_some(true)
            );
            assert_eq!(
                state.kurtosis(count).map(f64::is_nan),
                (count >= 4).then_some(true)
            );
        }
    }

    #[test]
    fn unequal_partitions_translate_all_four_moments() {
        let values: [f64; 6] = [-3.0, 1.0, 2.0, 3.0, 7.0, 14.0];
        let expected = |p| values.iter().map(|&v| (v - 4.0).powi(p)).sum::<f64>();
        for cut in 1..=values.len() {
            let mut state = moments(&values[..cut]);
            if cut < values.len() {
                state.merge(
                    moments(&values[cut..]),
                    cut as i64,
                    (values.len() - cut) as i64,
                );
            }
            for (actual, reference) in [
                (state.mean, 4.0),
                (state.m2, expected(2)),
                (state.m3, expected(3)),
                (state.m4, expected(4)),
            ] {
                assert!((actual - reference).abs() <= reference.abs() * 1e-12);
            }
        }
        let state = moments(&[1.0, 2.0, 3.0, 4.0]);
        assert!(state.skewness(4).unwrap().abs() < 1e-12);
        assert!((state.kurtosis(4).unwrap() + 1.2).abs() < 1e-12);
    }

    #[test]
    fn kurtosis_divides_the_count_factor_before_scaling_the_fourth_moment() {
        let s = moments(&[-3e76, -3e76, 3e76, 3e76]);
        assert!((60.0 * s.m4).is_infinite());
        assert_eq!(s.kurtosis(4).unwrap().round(), -6.0);
    }

    #[test]
    fn geometric_mean_observes_ieee_log_domain() {
        assert!(LogSum::default().mean(0).is_none());
        for x in [0.0, -1.0, f64::INFINITY, f64::NAN] {
            let mut state = LogSum::default();
            state.update(x);
            let value = state.mean(1).unwrap();
            if x < 0.0 || x.is_nan() {
                assert!(value.is_nan());
            } else {
                assert_eq!(value, x);
            }
        }
    }
}
