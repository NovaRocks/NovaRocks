// SPDX-License-Identifier: Apache-2.0

//! One change of custody per source. Poll, cleanup and retirement loans
//! return through their original slots, even across a statement deadline.

use super::*;
use crate::cancellation::{StatementCut, StatementDecision};
use crate::reclaim::{DetachedQuery, QueryWorkKind};
use tokio::time::Instant;

pub(super) struct OriginalTurn<'a>(pub(super) &'a StatementActionSource);

impl Drop for OriginalTurn<'_> {
    fn drop(&mut self) {
        let detached = {
            let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            state.driving = false;
            state.detached
        };
        if detached {
            self.0.wake.background.wake();
        }
        self.0.changed.notify_one();
    }
}

impl StatementActionWaiter {
    /// A role-owned observer holds no borrowed action or execution owner.
    /// Abandoning the caller cannot abandon an accepted residual.
    pub fn monitor(&self) -> impl std::future::Future<Output = ()> + Send + 'static + use<> {
        let source = self.source.clone();
        let service = self.service.clone();
        async move { source.observe(service).await }
    }
}

impl StatementActionSource {
    pub(crate) fn is_detached(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .detached
    }

    /// Called under the original registration lock. Receipt transfer and
    /// deadline disposition inspect the same source before moving the owner.
    pub(crate) fn cut_if_due(&self, decision: &Arc<StatementDecision>) -> Option<StatementCut> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.delivered || state.detached || state.settled {
            return None;
        }
        let cut = decision.cut_if_due()?;
        state.detached = true;
        Some(cut)
    }

    fn detach_residual(self: &Arc<Self>, service: &QueryControlService) -> bool {
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.detached
                || !(state.delivered || state.settled)
                || (state.failure.is_none() && state.retirement_complete)
            {
                return false;
            }
            state.detached = true;
        }
        service.port.retire_statement_action_source(self)
    }

    /// The caller holds a strong source until the reclaimer accepts it.
    /// Never poll, unwind or dismantle an unproven original.
    pub(crate) fn detach_failed(self: &Arc<Self>, service: &QueryControlService) -> bool {
        let (blocked, delivered) = {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.failure.is_none() || state.detached {
                return false;
            }
            (state.business_failed, state.delivered || state.settled)
        };
        if delivered {
            return self.detach_residual(service);
        }
        if !blocked {
            return false;
        }
        let decision = self.decision.as_ref().expect("SQL registration");
        decision.fail(QueryServiceError::new(
            crate::session_error::QueryServiceErrorKind::Internal,
            "statement action could not confirm local exit",
        ));
        decision.shorten_cleanup(Instant::now());
        service.cut_statement(decision, Some(self)).is_some()
    }

    async fn observe(self: Arc<Self>, service: QueryControlService) {
        let decision = self.decision.as_ref().expect("SQL registration").clone();
        let reclaimer = service.reclaimer().expect("role cleanup").clone();
        let info = |kind, at: Instant| DetachedQuery {
            query_id: decision.query_id().clone(),
            kind,
            waited: at.elapsed(),
            effects: decision.facts(),
        };
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.is_detached() || self.can_retire() {
                return;
            }
            if self.detach_failed(&service) {
                self.waiter.wake();
                let started = decision.first().map_or_else(Instant::now, |f| f.at);
                reclaimer.retain(
                    info(decision.cleanup_kind(), started),
                    Box::new(self.clone()),
                );
                return;
            }
            let (delivered, local) = {
                let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                (state.delivered || state.settled, state.local_since)
            };
            let started = tokio::select! {
                () = changed => continue,
                at = async {
                    if let Some(local) = local.filter(|_| delivered) {
                        decision.cleanup_due(local).await
                    } else {
                        decision.due().await.at
                    }
                } => at,
            };
            let kind = if delivered {
                if !self.detach_residual(&service) {
                    continue;
                }
                QueryWorkKind::SuccessResidual
            } else {
                if service.cut_statement(&decision, Some(&self)).is_none() {
                    if self.is_detached() {
                        return;
                    }
                    continue;
                }
                self.abandoned.store(true, Ordering::Release);
                self.waiter.wake();
                decision.cleanup_kind()
            };
            let source = self.clone();
            let control = service.clone();
            reclaimer.continue_cleanup(
                info(kind, started),
                Box::pin(async move {
                    let _control = control;
                    std::future::poll_fn(|cx| {
                        source.wake.background.register(cx.waker());
                        if source
                            .state
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .driving
                        {
                            return Poll::Pending;
                        }
                        source.poll_body();
                        if source.failure().is_some() {
                            return Poll::Ready(Err(Box::new(source.clone()) as Box<dyn Send>));
                        }
                        if source.can_retire() {
                            Poll::Ready(Ok("retired"))
                        } else {
                            Poll::Pending
                        }
                    })
                    .await
                }),
            );
            return;
        }
    }
}
