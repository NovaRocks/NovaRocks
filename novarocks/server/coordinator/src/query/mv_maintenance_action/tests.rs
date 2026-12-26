// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_api::connector::ConnectorMvStorageRole::{
    AggregateState, Result as ResultTable,
};
use novarocks_table_maintenance::MaintenanceActionOutcome;
use novarocks_workload_control::{
    CancellationReason, ResourceConfig, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
};
use std::task::Waker;

struct Table {
    output: StepOutput,
    pending: bool,
    effect: Effect,
    cleanup: ResidualDisposition,
}

impl GovernedStatementAction for Table {
    fn external_effect_disposition(&self) -> Option<Effect> {
        (!self.pending).then_some(self.effect)
    }

    fn poll_action(
        &mut self,
        _: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if std::mem::take(&mut self.pending) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.effect == Effect::CommitUnknown {
            return Poll::Ready(Err(internal_error("state publication unknown")));
        }
        Poll::Ready(
            self.output
                .complete(MaintenanceActionOutcome::Procedure { metrics: None }),
        )
    }

    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), Health> {
        assert!(target.is_none());
        *target = Some(Box::new(Exit {
            pending: true,
            disposition: self.cleanup,
        }));
        Ok(())
    }
}

struct Exit {
    pending: bool,
    disposition: ResidualDisposition,
}
impl GovernedStatementResidual for Exit {
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, Health>> {
        if std::mem::take(&mut self.pending) {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(self.disposition))
        }
    }
}

fn table(effect: Effect, cleanup: ResidualDisposition) -> Step {
    let output = StepOutput::default();
    Step {
        action: Box::new(Table {
            pending: true,
            output: output.clone(),
            effect,
            cleanup,
        }),
        output,
    }
}

fn with_owner(test: impl FnOnce(&mut GovernedActionContext<'_>, &mut Context<'_>)) {
    let control = WorkloadControl::try_new(
        WorkloadConfig::default(),
        ResourceConfig {
            total_bytes: 1024 * 1024,
            control_bytes: 1024,
            per_scope_bytes: 1024 * 1024 - 1024,
        },
    )
    .unwrap();
    control.mark_ready().unwrap();
    let root = control
        .root_admission()
        .try_begin_root(WorkRequest::new(WorkClass::Management))
        .unwrap();
    let scope = root.owner.scope();
    let cancellation = scope.cancellation().unwrap();
    let mut slot = Some(root.owner);
    let mut cx = Context::from_waker(Waker::noop());
    test(
        &mut GovernedActionContext::new(&scope, &mut slot, &cancellation, None, None),
        &mut cx,
    );
    slot.take().unwrap().complete();
    root.business.release();
}

fn first_step(
    owner: &mut GovernedActionContext<'_>,
    cx: &mut Context<'_>,
    cleanup: ResidualDisposition,
) -> Sequence {
    let mut sequence = Sequence {
        step: Some(table(Effect::KnownCommitted, cleanup)),
        ..Default::default()
    };
    assert!(sequence.poll_table(owner, cx, ResultTable).is_pending());
    assert_eq!(sequence.next, 0);
    assert!(matches!(
        sequence.poll_table(owner, cx, ResultTable),
        Poll::Ready(Ok(MaintenanceActionOutcome::Procedure { metrics: None }))
    ));
    assert_eq!(sequence.next, 1);
    assert_eq!(sequence.effect, Some(Effect::KnownCommitted));
    assert!(sequence.step.is_none());
    assert!(sequence.poll_exit(cx).is_pending());
    assert!(sequence.residual.is_some());
    sequence
}

#[test]
fn state_unknown_keeps_original_failure_and_earlier_committed_effect() {
    with_owner(|owner, cx| {
        let mut sequence = first_step(owner, cx, ResidualDisposition::Retired);
        assert!(sequence.poll_exit(cx).is_ready());
        check_before_start(owner).unwrap();
        sequence.step = Some(table(Effect::CommitUnknown, ResidualDisposition::Retired));
        assert!(sequence.poll_table(owner, cx, AggregateState).is_pending());
        let Poll::Ready(Err(error)) = sequence.poll_table(owner, cx, AggregateState) else {
            panic!("expected original failure")
        };
        assert_eq!(error.message(), "state publication unknown");
        assert_eq!(sequence.effect, Some(Effect::KnownCommitted));
        assert_eq!(sequence.next, 1);
        let failed = sequence.step.as_ref().unwrap();
        assert_eq!(
            failed.action.external_effect_disposition(),
            Some(Effect::CommitUnknown)
        );
        assert!(failed.output.take().is_err());
    });
}

#[test]
fn cancellation_between_tables_and_unproven_exit_prevent_the_next_start() {
    with_owner(|owner, cx| {
        let mut sequence = first_step(owner, cx, ResidualDisposition::Retired);
        owner
            .execution_owner_slot()
            .as_ref()
            .unwrap()
            .cancel(CancellationReason::Requested);
        assert!(sequence.poll_exit(cx).is_ready());
        assert!(check_before_start(owner).is_err());
        assert!(sequence.step.is_none());
    });
    with_owner(|owner, cx| {
        let mut sequence = first_step(owner, cx, ResidualDisposition::Retained);
        assert!(sequence.poll_exit(cx).is_pending());
        assert!(sequence.health.is_some());
        assert!(sequence.residual.is_some());
        assert!(sequence.step.is_none());
    });
}
