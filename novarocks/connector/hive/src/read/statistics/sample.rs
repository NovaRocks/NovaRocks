// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;

fn compare(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

// Guava's hashUnencodedChars writes each Java char little-endian. asLong()
// compares the first eight bytes as a signed long.
fn rank(id: &str) -> i64 {
    let bytes: Vec<_> = id.encode_utf16().flat_map(u16::to_le_bytes).collect();
    murmur3::murmur3_x64_128(&mut bytes.as_slice(), 0)
        .expect("reading an in-memory byte slice cannot fail") as i64
}

pub(super) fn choose<'a>(ids: &[&'a str], capacity: usize) -> Vec<&'a str> {
    if ids.len() <= capacity {
        return ids.to_vec();
    }
    let mut min = ids[0];
    let mut max = min;
    for &id in &ids[1..] {
        if compare(id, min).is_lt() {
            min = id;
        } else if compare(id, max).is_gt() {
            max = id;
        }
    }
    let mut sample = vec![min];
    if capacity > 1 {
        sample.push(max);
    }
    if capacity > 2 {
        let mut middle: Vec<_> = ids
            .iter()
            .copied()
            .filter(|&id| id != min && id != max)
            .map(|id| (rank(id), id))
            .collect();
        middle.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| compare(a.1, b.1)));
        sample.extend(middle.into_iter().take(capacity - 2).map(|(_, id)| id));
    }
    sample
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_names_match_the_484_sample_even_when_reordered() {
        let ids = [
            "p1=string1/p2=1234",
            "p1=string2/p2=2345",
            "p1=string3/p2=3456",
            "p1=string4/p2=4567",
            "p1=string5/p2=5678",
        ];
        for order in [ids, [ids[2], ids[4], ids[3], ids[1], ids[0]]] {
            assert_eq!(choose(&order, 1), [ids[0]]);
            assert_eq!(choose(&order, 2), [ids[0], ids[4]]);
            assert_eq!(choose(&order, 3), [ids[0], ids[4], ids[3]]);
            assert_eq!(choose(&order, 5), order);
        }
        assert_eq!(choose(&["p=\u{e000}", "p=\u{10000}"], 1), ["p=\u{10000}"]);
    }
}
