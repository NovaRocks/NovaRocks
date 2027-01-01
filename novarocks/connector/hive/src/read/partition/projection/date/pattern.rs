// SPDX-License-Identifier: Apache-2.0

//! Translate complete calendar dates and UTC clock fields. Keep literals
//! distinct from pattern letters when determining the implicit interval.
use chrono::{
    NaiveDateTime, NaiveTime,
    format::{Parsed, StrftimeItems, parse},
};

pub(super) struct Pattern {
    pattern: String,
    pub(super) time: bool,
    pub(super) default_days: bool,
}

impl Pattern {
    pub(super) fn new(raw: &str) -> Option<Self> {
        let mut chars = raw.chars().peekable();
        let mut pattern = String::new();
        let (mut quoted, mut day, mut time) = (false, false, false);
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                if chars.next_if_eq(&'\'').is_some() {
                    pattern.push('\'');
                } else {
                    quoted = !quoted;
                }
                continue;
            }
            if quoted || !ch.is_ascii_alphabetic() {
                if !quoted && "[]{}#".contains(ch) {
                    return None;
                }
                if ch == '%' {
                    pattern.push('%');
                }
                pattern.push(ch);
                continue;
            }
            let mut count = 1;
            while chars.next_if_eq(&ch).is_some() {
                count += 1;
            }
            day |= ch == 'd';
            time |= "HmsS".contains(ch);
            pattern.push_str(match (ch, count) {
                ('y' | 'u', 4) => "%Y",
                ('M' | 'L', 1) => "%-m",
                ('M' | 'L', 2) => "%m",
                ('M' | 'L', 3) => "%b",
                ('M' | 'L', 4) => "%B",
                ('d', 1) => "%-d",
                ('d', 2) => "%d",
                ('D', 1) => "%-j",
                ('D', 3) => "%j",
                ('H', 1) => "%-H",
                ('H', 2) => "%H",
                ('m', 1) => "%-M",
                ('m', 2) => "%M",
                ('s', 1) => "%-S",
                ('s', 2) => "%S",
                ('S', 3) => "%3f",
                ('S', 6) => "%6f",
                ('S', 9) => "%9f",
                _ => return None,
            });
        }
        (!quoted).then_some(Self {
            pattern,
            time,
            default_days: day && !time,
        })
    }

    pub(super) fn render(&self, t: NaiveDateTime) -> String {
        t.format(&self.pattern).to_string()
    }

    pub(super) fn parse(&self, text: &str) -> Option<NaiveDateTime> {
        let mut parsed = Parsed::new();
        parse(&mut parsed, text, StrftimeItems::new(&self.pattern)).ok()?;
        let date = parsed.to_naive_date().ok()?;
        let time = if self.time {
            if parsed.minute().is_none() {
                parsed.set_minute(0).ok()?;
            }
            parsed.to_naive_time().ok()?
        } else {
            NaiveTime::MIN
        };
        let result = date.and_time(time);
        (self.render(result) == text).then_some(result)
    }
}
