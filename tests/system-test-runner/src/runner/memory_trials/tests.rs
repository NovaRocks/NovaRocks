// SPDX-License-Identifier: Apache-2.0
use super::*;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[test]
fn original_work_is_checked_on_both_sides_of_parent_release() {
    let mut history = vec![];
    paired(
        |peer| {
            peer.bound(Duration::from_secs(10))?;
            for step in ["low", "high"] {
                let mut calls = 0;
                peer.enter(step, deadline())?;
                peer.overlap(step, deadline(), || {
                    calls += 1;
                    Ok(())
                })?;
                assert_eq!(calls, 2);
            }
            Ok(())
        },
        &mut history,
    )
    .unwrap();
    assert_eq!(
        history.iter().filter(|r| r["phase"] == "Confirm").count(),
        2
    );
}

#[test]
fn repeated_wrong_or_incomplete_phases_never_prove_overlap() {
    for side in 0..2 {
        for broken in ["duplicate", "wrong", "early", "lost", "inactive", "timeout"] {
            let result = paired(
                |peer| {
                    peer.bound(Duration::from_secs(10))?;
                    let selected = side == peer.side;
                    if selected && broken == "early" {
                        return Ok(());
                    }
                    if selected && broken == "lost" {
                        bail!("lost input");
                    }
                    let name = if selected && broken == "wrong" {
                        "other"
                    } else {
                        "original"
                    };
                    let mut calls = 0;
                    let until = if selected && broken == "timeout" {
                        Instant::now()
                    } else {
                        deadline()
                    };
                    peer.overlap(name, until, || {
                        calls += 1;
                        ensure!(
                            !(selected && calls == 2 && broken == "inactive"),
                            "inactive"
                        );
                        Ok(())
                    })?;
                    if broken == "duplicate" {
                        peer.overlap(name, deadline(), || Ok(()))?;
                    }
                    Ok(())
                },
                &mut vec![],
            );
            assert!(result.is_err(), "{side} {broken}");
        }
    }
}

#[test]
fn both_failure_records_survive_cleanup() {
    let result = paired(|peer| bail!("cleanup {}", peer.side), &mut vec![])
        .unwrap_err()
        .to_string();
    assert!(result.contains("cleanup 0") && result.contains("cleanup 1"));
    assert!(paired(|_| Ok(()), &mut vec![]).is_err());
}

#[test]
fn page_permission_belongs_only_to_the_last_confirmed_original_step() {
    let mut order = Order::default();
    order.advance(Phase::Bound, "bindings").unwrap();
    assert!(order.advance(Phase::Pages(4096), "slow").is_err());
    order.advance(Phase::Active, "slow").unwrap();
    assert!(order.advance(Phase::Pages(4096), "slow").is_err());
    order.advance(Phase::Confirm, "slow").unwrap();
    order.advance(Phase::Pages(4096), "slow").unwrap();
    assert!(order.advance(Phase::Pages(4096), "slow").is_err());
    order.advance(Phase::Active, "normal").unwrap();
    order.advance(Phase::Confirm, "normal").unwrap();
    assert!(order.advance(Phase::Pages(4096), "slow").is_err());
}

#[test]
fn neither_worker_starts_if_the_pair_disagrees_or_exceeds_the_combined_budget() {
    for (sizes, cause) in [
        ([4096, 8192], "different paired phases"),
        ([u64::MAX; 2], "paired budget overflow"),
    ] {
        let started = AtomicBool::new(false);
        let mut history = vec![];
        let error = paired(
            |peer| {
                peer.bound(Duration::from_secs(10))?;
                peer.overlap("slow", deadline(), || Ok(()))?;
                peer.before_pages("slow", sizes[peer.side], deadline())?;
                started.store(true, Ordering::Release);
                Ok(())
            },
            &mut history,
        )
        .unwrap_err();
        assert!(error.to_string().contains(cause), "{error:#}");
        assert!(!started.load(Ordering::Acquire));
    }
}

#[test]
fn the_parent_checks_both_pending_allocations_once_before_either_starts() {
    use std::sync::atomic::AtomicUsize;

    for available in [8191, 8192] {
        let ready = AtomicUsize::new(0);
        let started = AtomicUsize::new(0);
        let mut checks = 0;
        let mut history = vec![];
        let result = paired_with_headroom(
            |peer| {
                peer.bound(Duration::from_secs(10))?;
                peer.overlap("slow", deadline(), || Ok(()))?;
                ready.fetch_add(1, Ordering::SeqCst);
                peer.before_pages("slow", 4096, deadline())?;
                started.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            &mut history,
            |bytes, copies| {
                checks += 1;
                assert_eq!(ready.load(Ordering::SeqCst), 2);
                assert_eq!(started.load(Ordering::SeqCst), 0);
                assert_eq!((bytes, copies), (4096, 2));
                ensure!(bytes * copies <= available, "insufficient pair headroom");
                Ok(json!({"required":bytes*copies}))
            },
        );
        assert_eq!(checks, 1);
        if available == 8192 {
            result.unwrap();
            assert_eq!(started.load(Ordering::SeqCst), 2);
            assert!(
                history
                    .iter()
                    .any(|row| row["page_headroom"]["required"] == 8192)
            );
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("insufficient pair headroom")
            );
            assert_eq!(started.load(Ordering::SeqCst), 0);
        }
    }
}
