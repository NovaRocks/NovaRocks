// SPDX-License-Identifier: Apache-2.0

pub(crate) fn escape(text: &str) -> String {
    if text.is_empty() {
        return "__HIVE_DEFAULT_PARTITION__".into();
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        // The Hive character set is intentionally different from URL encoding.
        if c < ' ' || "\"#%'*/:=?\\\x7f{[]^".contains(c) {
            use std::fmt::Write;
            write!(out, "%{:02X}", c as u32).expect("writing to a string");
        } else {
            out.push(c);
        }
    }
    out
}

pub(crate) fn make_name(columns: &[String], values: &[String]) -> String {
    columns
        .iter()
        .zip(values)
        .map(|(column, value)| format!("{}={}", escape(&column.to_lowercase()), escape(value)))
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::make_name;
    #[test]
    fn only_column_names_are_folded_before_escaping() {
        assert_eq!(
            make_name(
                &["P".into(), "Ds/Key".into(), "x".into()],
                &["007".into(), "A=b/雪".into(), "".into()]
            ),
            "p=007/ds%2Fkey=A%3Db%2F雪/x=__HIVE_DEFAULT_PARTITION__"
        );
    }
}
