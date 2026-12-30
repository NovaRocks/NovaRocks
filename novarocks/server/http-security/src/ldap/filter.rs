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

//! Search filters are written for JNDI. Substitute its `{0}` arguments, then
//! rewrite the spaces and extra parentheses it tolerates into RFC 4515 text.

type Result<T> = std::result::Result<T, &'static str>;

/// Substitute escaped arguments and return a filter accepted by `ldap3`.
pub(super) fn render(template: &str, arguments: &[&str]) -> Result<String> {
    normalize(&substitute(template, arguments)?)
}

fn substitute(template: &str, arguments: &[&str]) -> Result<String> {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        rest = &rest[open + 1..];
        if out.ends_with('\\') {
            out.push('{');
            continue;
        }
        let (index, tail) = rest.split_once('}').ok_or("unbalanced filter argument")?;
        let argument = index
            .parse::<usize>()
            .ok()
            .and_then(|index| arguments.get(index))
            .ok_or("unknown filter argument")?;
        out.push_str(&ldap3::ldap_escape(*argument));
        rest = tail;
    }
    out.push_str(rest);
    Ok(out)
}

/// Rewrite a filter whose arguments, if any, are already substituted.
pub(super) fn normalize(text: &str) -> Result<String> {
    let mut parser = Parser {
        text,
        at: 0,
        out: String::with_capacity(text.len()),
    };
    parser.skip_spaces();
    match parser.peek() {
        None => return Err("empty filter"),
        Some(b'(') => {
            parser.at += 1;
            parser.body()?;
            parser.skip_spaces();
            if parser.peek().is_some() {
                return Err("text after the filter");
            }
        }
        // The outermost parentheses are optional around a single condition.
        Some(_) => parser.item(&text[parser.at..])?,
    }
    ldap3::parse_filter(&parser.out).map_err(|()| "invalid filter condition")?;
    Ok(parser.out)
}

struct Parser<'a> {
    text: &'a str,
    at: usize,
    out: String,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    fn skip_spaces(&mut self) {
        while self.peek() == Some(b' ') {
            self.at += 1;
        }
    }

    /// One filter after its opening parenthesis, including the closing one.
    fn body(&mut self) -> Result<()> {
        match self.peek() {
            Some(operator @ (b'&' | b'|' | b'!')) => {
                self.at += 1;
                self.list(operator)
            }
            _ => {
                let start = self.at;
                let end = self.closing()?;
                self.at = end + 1;
                let text = self.text;
                self.item(&text[start..end])
            }
        }
    }

    fn list(&mut self, operator: u8) -> Result<()> {
        self.out.push('(');
        self.out.push(operator.into());
        let mut filters = 0;
        loop {
            self.skip_spaces();
            match self.peek() {
                Some(b')') => break,
                Some(b'(') => filters += self.element()?,
                Some(_) => return Err("text between filters"),
                None => return Err("unbalanced parentheses"),
            }
        }
        if operator == b'!' && filters != 1 {
            return Err("negation requires one filter");
        }
        self.at += 1;
        self.out.push(')');
        Ok(())
    }

    /// A list element may be wrapped in one more pair of parentheses, which
    /// then contributes each enclosed filter to the surrounding list.
    fn element(&mut self) -> Result<usize> {
        self.at += 1;
        self.skip_spaces();
        if self.peek() != Some(b'(') {
            return self.body().map(|()| 1);
        }
        let mut filters = 0;
        while self.peek() != Some(b')') {
            self.skip_spaces();
            if self.peek() != Some(b'(') {
                return Err("unbalanced parentheses");
            }
            self.at += 1;
            self.skip_spaces();
            self.body()?;
            filters += 1;
        }
        self.at += 1;
        Ok(filters)
    }

    /// Position of the parenthesis closing the condition at the cursor. The
    /// value may contain balanced parentheses.
    fn closing(&self) -> Result<usize> {
        let mut depth = 0;
        let mut bytes = self.text.bytes().enumerate().skip(self.at);
        while let Some((at, byte)) = bytes.next() {
            match byte {
                b'\\' => {
                    bytes.next();
                }
                b'(' => depth += 1,
                b')' if depth == 0 => return Ok(at),
                b')' => depth -= 1,
                _ => {}
            }
        }
        Err("unbalanced parentheses")
    }

    fn item(&mut self, item: &str) -> Result<()> {
        let (attribute, value) = item.split_once('=').ok_or("missing equals sign")?;
        // Only an equality match has wildcards. Its operator is `=` alone.
        let equality = !attribute.ends_with(['>', '<', '~', ':']);
        if equality && value.len() > 1 && value.bytes().all(|byte| byte == b'*') {
            return Err("empty substring match");
        }
        self.out.push('(');
        self.out.push_str(attribute);
        self.out.push('=');
        let mut bytes = value.bytes();
        let mut wildcard = false;
        while let Some(mut byte) = bytes.next() {
            if byte == b'*' && equality {
                if !wildcard {
                    self.out.push('*');
                }
                wildcard = true;
                continue;
            }
            wildcard = false;
            if byte == b'\\' {
                byte = bytes.next().ok_or("incomplete escape")?;
                if let Some(high) = hex(byte) {
                    let low = bytes.next().and_then(hex).ok_or("incomplete escape")?;
                    byte = high << 4 | low;
                }
            }
            if byte.is_ascii() && !b"*()\\\0".contains(&byte) {
                self.out.push(byte.into());
            } else {
                self.out.push('\\');
                self.out.push_str(&hex::encode([byte]));
            }
        }
        self.out.push(')');
        Ok(())
    }
}

fn hex(digit: u8) -> Option<u8> {
    char::from(digit).to_digit(16).map(|value| value as u8)
}

#[cfg(test)]
mod tests;
