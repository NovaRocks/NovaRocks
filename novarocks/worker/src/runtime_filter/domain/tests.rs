use novarocks_execution::runtime_filter::{
    LogicalVersion, PartitionId, ProducerSequence, RuntimeFilterChannelId,
    contribution::{MembershipValues, ValueDomainDelta},
};

use super::{
    BackendCoverage, BackendCoverageProgress, BackendCoverageState, BackendCoverageWitnessId,
    BackendInstallPolicy, BackendInstallPolicyError, BackendLogicalSnapshot,
    BackendProducerStreamIdentity, BackendReducedLogicalDomain, BackendReducedLogicalSnapshot,
    BackendReductionApply, BackendReductionState, reduction_state::BoundedMembershipLimits,
};
use crate::runtime_filter::fixture::WorkerRuntimeFilterFixture;

#[test]
fn membership_install_accepts_only_its_exact_execution_contribution() {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let policy = BackendInstallPolicy::new(
        fixture.identity(),
        fixture.producer_contract(),
        fixture.coverage(),
        1024,
    )
    .expect("fixture is a valid Backend install policy");

    let snapshot = BackendLogicalSnapshot::new(
        &policy,
        LogicalVersion::FIRST,
        fixture.membership_contribution(),
    )
    .expect("matching canonical contribution is accepted");
    assert_eq!(snapshot.logical_version(), LogicalVersion::FIRST);
    assert!(
        BackendLogicalSnapshot::new(
            &policy,
            LogicalVersion::FIRST,
            fixture.contribution_with_digest([99; 32]),
        )
        .is_err()
    );
}

fn reduction_state(policy: BackendInstallPolicy) -> BackendReductionState {
    BackendReductionState::new(
        policy,
        BoundedMembershipLimits {
            artifact_budget: Some(4096),
            accepts_empty_artifact: true,
            coordinator_budget: None,
        },
    )
    .unwrap()
}

fn completed_values(state: &BackendReductionState) -> MembershipValues {
    let snapshot = state
        .prepare_bounded_completion(false)
        .unwrap()
        .and_then(|completed| completed.artifact)
        .expect("the whole set fits the artifact budget");
    let BackendReducedLogicalDomain::Membership(domain) = snapshot.domain() else {
        panic!("a membership filter completes with a key set")
    };
    domain.values().clone()
}

#[test]
fn a_contribution_above_the_installed_budget_is_refused() {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let contribution = fixture.membership_contribution();
    let bytes = contribution.canonical_bytes().as_ref().len();
    let decode = |max_contribution_bytes| {
        BackendInstallPolicy::new(
            fixture.identity(),
            fixture.producer_contract(),
            fixture.coverage(),
            max_contribution_bytes,
        )
        .unwrap()
        .decode_contribution(&contribution)
    };
    assert!(decode(bytes).is_ok());
    assert_eq!(
        decode(bytes - 1),
        Err(BackendInstallPolicyError::ContributionTooLarge)
    );
}

#[test]
fn membership_reduction_completes_with_the_batches_of_every_stream() {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let policy = BackendInstallPolicy::new(
        fixture.identity(),
        fixture.producer_contract(),
        fixture.coverage(),
        1024,
    )
    .unwrap();
    let channel = policy.channel();
    let mut state = reduction_state(policy);
    for (version, (task, sequence, values)) in
        (1..).zip([(31, 0, [3, 9]), (31, 1, [12, 18]), (41, 0, [21, 27])])
    {
        let (outcome, snapshot) = state
            .submit(
                BackendProducerStreamIdentity::new(
                    channel,
                    novarocks_cluster_types::UniqueId::new(task, 37),
                    PartitionId::new(0),
                ),
                ProducerSequence::new(sequence),
                fixture.membership_contribution_with_values(values),
            )
            .unwrap();
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::new(version)
            }
        );
        // A set that may still grow is never published.
        assert_eq!(snapshot, None);
        assert_eq!(state.latest_snapshot(), None);
    }
    assert_eq!(
        completed_values(&state),
        MembershipValues::int64([3, 9, 12, 18, 21, 27])
    );
}

#[test]
fn reduced_membership_snapshot_keeps_execution_domain_and_backend_publication_identity() {
    let snapshot = BackendReducedLogicalSnapshot::membership(
        RuntimeFilterChannelId::new(9),
        LogicalVersion::FIRST,
        ValueDomainDelta::new(MembershipValues::int64([3, 9]), false),
    );
    assert_eq!(snapshot.channel_id(), RuntimeFilterChannelId::new(9));
    assert_eq!(snapshot.logical_version(), LogicalVersion::FIRST);
    assert!(matches!(
        snapshot.domain(),
        BackendReducedLogicalDomain::Membership(domain)
            if domain.values() == &MembershipValues::int64([3, 9])
    ));
}

#[test]
fn coverage_is_three_valued_and_terminal_witnesses_do_not_regress() {
    let left = BackendCoverageWitnessId::new(1);
    let right = BackendCoverageWitnessId::new(2);
    let coverage = BackendCoverage::all_of([
        BackendCoverage::witness(left),
        BackendCoverage::any_of([BackendCoverage::witness(right)]).expect("valid nested coverage"),
    ])
    .expect("non-empty coverage is valid");
    let mut state = BackendCoverageState::new(&coverage).expect("coverage has all witnesses");

    assert_eq!(state.progress(&coverage), BackendCoverageProgress::Pending);
    assert!(state.mark_satisfied(left));
    assert_eq!(state.progress(&coverage), BackendCoverageProgress::Pending);
    assert!(state.mark_impossible(right));
    assert_eq!(
        state.progress(&coverage),
        BackendCoverageProgress::Impossible
    );
    assert!(!state.mark_satisfied(right));
}
