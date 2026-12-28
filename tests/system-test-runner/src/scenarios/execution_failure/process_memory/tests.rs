// SPDX-License-Identifier: Apache-2.0
use super::*;

#[test]
fn pressure_list_includes_the_fixed_metadata_and_checks_both_sums() {
    let p = 369 * MIB;
    for page in [4096, 16384] {
        let window = |plan, node, process, requested, other| {
            window_of(page, plan, node, process, requested, other)
        };
        let action = window(PagePlan::Normal, 0, p, p, 145 * MIB).unwrap();
        assert_eq!(action.chunks, [1, 16, 32, 64, 256].map(|v| v * MIB));
        assert_eq!(action.page_bytes, page);
        assert_eq!(action.budget_bytes, p + 6 * page);
        assert!(window(PagePlan::Normal, 0, p, p - 1, 0).is_err());
        assert!(window(PagePlan::Normal, 0, p, p, u64::MAX).is_err());
        let max = u64::MAX / page * page;
        assert!(window(PagePlan::Normal, 0, max, max, 0).is_err());
        assert!(window(PagePlan::Correction, 1, 100 * MIB, 89 * MIB, MIB).is_err());
        assert!(window(PagePlan::Overlap, 0, 100 * MIB, 90 * MIB, 10 * MIB).is_err());
        assert!(window(PagePlan::Overlap, 0, 100 * MIB, 90 * MIB, MIB).is_ok());
        let layout = budget::overlap_layout(page);
        let process = layout.0 * MIB * 9 / 10;
        let resident = process * 9 / 10 / page * page;
        assert!(window(PagePlan::Overlap, 0, process, resident, UNIT_BYTES).is_ok());
    }
}

fn cycles() -> [Value; 3] {
    [0,1,2].map(|i| {
        let t=i*10;
        json!({"cycle":i,"process":"a","p":100,"at_ns":t,"end_ns":t+5,
            "purge":"succeeded","before":{"epoch":i*2},
            "sample_bounds_ns":[[t+1,t+2],[t+3,t+4]],
            "after":{"j":110,"epoch":i*2+1},
            "protection":{"candidates":[{"query":[7,11],"q":20,"f":10,"attempts":[{"target":null}]}]}})
    })
}

#[test]
fn sustained_pressure_allows_equal_rising_and_falling_post_purge_readings() {
    let mut held = cycles();
    for j in [100, 110, 125] {
        held[2]["after"]["j"] = json!(j);
        protection::continuous(&held, &json!([7, 11])).unwrap();
    }
}

#[test]
fn no_skipping_an_intervening_low_sample_or_missing_cycle() {
    let check = |held: &[Value]| protection::continuous(held, &json!([7, 11]));
    let [first, _, last] = cycles();
    assert!(check(&[first, last]).is_err());
    let mut held = cycles();
    held[1]["after"]["j"] = json!(99);
    assert!(check(&held).is_err());
    let mut held = cycles();
    held[1]["sample_bounds_ns"][1][0] = json!(11);
    assert!(check(&held).is_err());
    let mut held = cycles();
    held[1]["after"]["epoch"] = json!(2);
    assert!(check(&held).is_err());
    let mut held = cycles();
    held[2]["protection"]["candidates"][0]["f"] = json!(20);
    assert!(check(&held).is_err());
}

#[test]
fn process_ties_use_the_full_signed_query_identity() {
    assert!(protection::id(&json!([-1, 12])).unwrap() < protection::id(&json!([1, 1])).unwrap());
    assert!(protection::id(&json!([2, -1])).unwrap() < protection::id(&json!([2, 0])).unwrap());
}
