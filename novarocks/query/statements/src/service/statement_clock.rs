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

use std::sync::Arc;
/// FE-local source for statement wall time. Deadlines keep their own
/// monotonic clock; packages receive only the frozen statement facts.
#[derive(Clone)]
pub struct StatementClock {
    default_zone: novarocks_scalar_types::TimeZoneKey,
    sample: Arc<dyn Fn() -> std::time::SystemTime + Send + Sync>,
}

impl Default for StatementClock {
    fn default() -> Self {
        Self {
            default_zone: novarocks_scalar_types::TimeZoneKey::UTC,
            sample: Arc::new(std::time::SystemTime::now),
        }
    }
}

impl StatementClock {
    pub fn set_default_zone(&mut self, zone: novarocks_scalar_types::TimeZoneKey) {
        self.default_zone = zone;
    }
    pub(crate) fn capture(
        &self,
    ) -> Result<
        (
            std::time::SystemTime,
            novarocks_scalar_types::StatementTimeEnvironment,
        ),
        &'static str,
    > {
        use std::time::UNIX_EPOCH;
        let time = (self.sample)();
        let nanos = match time.duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_nanos() as i128,
            Err(error) => -(error.duration().as_nanos() as i128),
        };
        let seconds = i64::try_from(nanos.div_euclid(1_000_000_000))
            .map_err(|_| "Statement start exceeds the signed UTC second range")?;
        let nanos = nanos.rem_euclid(1_000_000_000) as u32;
        let start = novarocks_scalar_types::StatementStartUtc::try_new(seconds, nanos)
            .ok_or("Statement start is not normalized")?;
        Ok((
            time,
            novarocks_scalar_types::StatementTimeEnvironment {
                locale: novarocks_scalar_types::TemporalLocale::English,
                start,
                zone: self.default_zone,
            },
        ))
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_statement_time() -> novarocks_scalar_types::StatementTimeEnvironment {
    novarocks_scalar_types::StatementTimeEnvironment {
        locale: novarocks_scalar_types::TemporalLocale::English,
        start: novarocks_scalar_types::StatementStartUtc::try_new(1, 234_567_890).unwrap(),
        zone: novarocks_scalar_types::TimeZoneKey::UTC,
    }
}

#[cfg(test)]
mod statement_clock_tests {
    use super::StatementClock;
    use novarocks_scalar_types::TimeZoneKey;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn statement_clock_samples_once_and_normalizes_a_negative_instant() {
        let samples = Arc::new(AtomicUsize::new(0));
        let clock = StatementClock {
            default_zone: TimeZoneKey::parse("America/New_York").unwrap(),
            sample: Arc::new({
                let samples = Arc::clone(&samples);
                move || {
                    let nth = samples.fetch_add(1, Ordering::Relaxed);
                    if nth == 0 {
                        UNIX_EPOCH - Duration::from_nanos(123)
                    } else {
                        UNIX_EPOCH + Duration::from_nanos(3)
                    }
                }
            }),
        };
        let (raw, first) = clock.capture().unwrap();
        assert_eq!(raw, UNIX_EPOCH - Duration::from_nanos(123));
        assert_eq!(
            (first.start.seconds(), first.start.nanos()),
            (-1, 999_999_877)
        );
        assert_eq!(first.zone, clock.default_zone);
        assert_eq!(samples.load(Ordering::Relaxed), 1);

        let (_, second) = clock.capture().unwrap();
        assert_eq!((second.start.seconds(), second.start.nanos()), (0, 3));
        assert_eq!(second.zone, first.zone);
    }
}
