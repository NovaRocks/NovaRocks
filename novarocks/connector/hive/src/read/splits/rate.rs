// SPDX-License-Identifier: Apache-2.0

//! Charge the batch at borrow time, including discarded and partial files.
//! Unused time buys up to a second of credit, as in the bursty limiter
//! used by Trino's ThrottledAsyncQueue. The first batch starts immediately.
use super::*;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::{Instant, Sleep};

pub(super) struct Rate {
    per_second: usize,
    next: Instant,
    credit: Duration,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Rate {
    pub(super) fn new(per_second: usize) -> Self {
        Self {
            per_second,
            next: Instant::now(),
            credit: Duration::ZERO,
            timer: None,
        }
    }

    fn reserve(&mut self, now: Instant, count: usize) -> Result<usize, Instant> {
        if now < self.next {
            return Err(self.next);
        }
        let count = count.min(self.per_second);
        let cost = Duration::from_secs_f64(count as f64 / self.per_second as f64);
        let credit = (self.credit + (now - self.next)).min(Duration::from_secs(1));
        self.next = now + cost.saturating_sub(credit);
        self.credit = credit.saturating_sub(cost);
        Ok(count)
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>, count: usize) -> Poll<usize> {
        loop {
            if let Some(timer) = self.timer.as_mut() {
                std::task::ready!(timer.as_mut().poll(cx));
                self.timer = None;
            }
            match self.reserve(Instant::now(), count) {
                Ok(n) => return Poll::Ready(n),
                Err(next) => self.timer = Some(Box::pin(tokio::time::sleep_until(next))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrow_is_capped_and_idle_credit_expires_after_one_second() {
        let mut rate = Rate::new(4);
        let start = rate.next;
        let quarter = Duration::from_millis(250);
        assert_eq!(rate.reserve(start, 8), Ok(4));
        assert_eq!(rate.reserve(start + quarter, 1), Err(start + quarter * 4));
        assert_eq!(rate.reserve(start + quarter * 4, 1), Ok(1));
        assert_eq!(
            rate.reserve(start + quarter * 4, 1),
            Err(start + quarter * 5)
        );
        let idle = start + quarter * 16;
        assert_eq!(rate.reserve(idle, 4), Ok(4));
        assert_eq!(rate.reserve(idle, 2), Ok(2));
        assert_eq!(rate.reserve(idle, 1), Err(idle + quarter * 2));
    }
}
