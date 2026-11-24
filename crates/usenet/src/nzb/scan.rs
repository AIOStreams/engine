//! The NZB grammar, strictly: anything outside it is an error, so a broken NZB fails when
//! parsed rather than as missing articles mid-stream. Hops between the few known tags and
//! materialises only what the model keeps.

use super::{NzbError, is_js_space};

pub(super) struct Document {
    pub meta: Vec<(String, String)>,
    pub files: Vec<ScannedFile>,
    /// Every message-id, back to back.
    pub ids: String,
}

pub(super) struct ScannedFile {
    pub subject: String,
    pub poster: Option<String>,
    pub date: Option<i64>,
    pub groups: Vec<String>,
    pub segments: Vec<ScannedSegment>,
}

#[derive(Clone, Copy)]
pub(super) struct ScannedSegment {
    /// Start and length in `Document::ids`.
    pub id: (u32, u32),
    /// 0 when absent.
    pub number: i64,
    pub bytes: i64,
}

pub(super) fn scan(buf: &[u8]) -> Result<Document, NzbError> {
    if buf.is_empty() {
        return Err(NzbError("empty document".into()));
    }
    Scanner {
        buf,
        pos: 0,
        doc: Document {
            meta: Vec::new(),
            files: Vec::new(),
            ids: String::new(),
        },
    }
    .run()
}

struct Scanner<'a> {
    buf: &'a [u8],
    pos: usize,
    doc: Document,
}

type Scan<T> = Result<T, NzbError>;

fn is_ws(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r')
}

fn is_name_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b':' | b'.')
}

impl<'a> Scanner<'a> {
    fn fail<T>(&self, why: impl Into<String>) -> Scan<T> {
        Err(NzbError(format!("{} (at byte {})", why.into(), self.pos)))
    }

    fn byte(&self, at: usize) -> u8 {
        self.buf.get(at).copied().unwrap_or(0)
    }

    fn find(&self, from: usize, needle: &[u8]) -> Option<usize> {
        let hay = self.buf.get(from..)?;
        let at = match needle {
            [byte] => memchr::memchr(*byte, hay),
            _ => memchr::memmem::find(hay, needle),
        };
        at.map(|i| from + i)
    }

    fn text(&self, start: usize, end: usize) -> String {
        String::from_utf8_lossy(&self.buf[start..end]).into_owned()
    }

    fn skip_ws(&mut self) {
        while self.pos < self.buf.len() && is_ws(self.buf[self.pos]) {
            self.pos += 1;
        }
    }

    /// Moves to the next `<`, with only whitespace before it; false at the end.
    fn next_tag(&mut self) -> Scan<bool> {
        let lt = self.find(self.pos, b"<");
        let end = lt.unwrap_or(self.buf.len());
        if self.buf[self.pos..end].iter().any(|&c| !is_ws(c)) {
            return self.fail(if lt.is_some() {
                "unexpected text content"
            } else {
                "unexpected trailing content"
            });
        }
        match lt {
            Some(lt) => {
                self.pos = lt;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// The element name after `<`, lowercased; leaves `pos` after it.
    fn read_name(&mut self) -> Scan<String> {
        let start = self.pos + 1;
        let mut i = start;
        while i < self.buf.len() && is_name_char(self.buf[i]) {
            i += 1;
        }
        if i == start {
            return self.fail("expected element name");
        }
        self.pos = i;
        Ok(self.text(start, i).to_lowercase())
    }

    /// Whether the element name after `<` is `expected`, any case; on a match `pos` moves past it.
    fn match_name(&mut self, expected: &[u8]) -> bool {
        let mut i = self.pos + 1;
        for &e in expected {
            if self.byte(i) | 0x20 != e {
                return false;
            }
            i += 1;
        }
        if i < self.buf.len() && is_name_char(self.buf[i]) {
            return false;
        }
        self.pos = i;
        true
    }

    /// Attribute name, value span and quote; `pos` ends after the closing quote.
    fn read_attribute(&mut self) -> Scan<((usize, usize), (usize, usize))> {
        let name_start = self.pos;
        while self.pos < self.buf.len() && is_name_char(self.buf[self.pos]) {
            self.pos += 1;
        }
        if self.pos == name_start {
            return self.fail("expected attribute name");
        }
        let name_end = self.pos;
        self.skip_ws();
        if self.byte(self.pos) != b'=' {
            return self.fail("expected = after attribute");
        }
        self.pos += 1;
        self.skip_ws();
        let quote = self.byte(self.pos);
        if quote != b'"' && quote != b'\'' {
            return self.fail("unquoted attribute");
        }
        self.pos += 1;
        let start = self.pos;
        let Some(close) = self.find(start, &[quote]) else {
            return self.fail("unterminated attribute value");
        };
        self.pos = close + 1;
        Ok(((name_start, name_end), (start, close)))
    }

    /// The end of a tag: true when self-closed. `pos` ends after `>`.
    fn tag_end(&mut self) -> Scan<Option<bool>> {
        self.skip_ws();
        if self.pos >= self.buf.len() {
            return self.fail("unterminated tag");
        }
        match self.buf[self.pos] {
            b'>' => {
                self.pos += 1;
                Ok(Some(false))
            }
            b'/' => {
                if self.byte(self.pos + 1) != b'>' {
                    return self.fail("malformed self-close");
                }
                self.pos += 2;
                Ok(Some(true))
            }
            _ => Ok(None),
        }
    }

    /// Attributes up to the tag's end, names lowercased and values decoded, the last of a
    /// name winning; and whether the tag self-closed.
    fn read_attributes(&mut self) -> Scan<(Vec<(String, String)>, bool)> {
        let mut attrs: Vec<(String, String)> = Vec::new();
        loop {
            if let Some(closed) = self.tag_end()? {
                return Ok((attrs, closed));
            }
            let ((ns, ne), (vs, ve)) = self.read_attribute()?;
            let name = self.text(ns, ne).to_lowercase();
            let value = decode_entities(&self.text(vs, ve))?;
            match attrs.iter_mut().find(|(n, _)| *n == name) {
                Some(slot) => slot.1 = value,
                None => attrs.push((name, value)),
            }
        }
    }

    /// Text content up to `</name>`, decoded and trimmed.
    fn read_leaf_text(&mut self, name: &[u8]) -> Scan<String> {
        let start = self.pos;
        let Some(lt) = self.find(start, b"<") else {
            return self.fail(format!("unterminated <{}>", String::from_utf8_lossy(name)));
        };
        let value = decode_entities(&self.text(start, lt))?
            .trim_matches(is_js_space)
            .to_string();
        self.pos = lt;
        self.expect_close(name)?;
        Ok(value)
    }

    /// Consumes `</name>` at `pos`.
    fn expect_close(&mut self, name: &[u8]) -> Scan<()> {
        let shown = String::from_utf8_lossy(name);
        if self.byte(self.pos + 1) != b'/' {
            return self.fail(format!("expected </{shown}>"));
        }
        let mut i = self.pos + 2;
        let mut k = 0;
        while k < name.len() && self.byte(i) | 0x20 == name[k] {
            i += 1;
            k += 1;
        }
        if k < name.len() || (i < self.buf.len() && is_name_char(self.buf[i])) {
            let start = self.pos + 2;
            let mut j = start;
            while j < self.buf.len() && is_name_char(self.buf[j]) {
                j += 1;
            }
            let got = self.text(start, j).to_lowercase();
            self.pos = j;
            return self.fail(format!("expected </{shown}>, got </{got}>"));
        }
        self.pos = i;
        self.skip_ws();
        if self.byte(self.pos) != b'>' {
            return self.fail(format!("malformed </{shown}>"));
        }
        self.pos += 1;
        Ok(())
    }

    /// Skips `<?...?>`, `<!--...-->` and `<!DOCTYPE ...>` at `pos`; CDATA is an error.
    fn skip_prolog(&mut self) -> Scan<bool> {
        match self.byte(self.pos + 1) {
            b'?' => {
                let Some(end) = self.find(self.pos + 2, b"?>") else {
                    return self.fail("unterminated processing instruction");
                };
                self.pos = end + 2;
                Ok(true)
            }
            b'!' => {
                if self.byte(self.pos + 2) == b'-' && self.byte(self.pos + 3) == b'-' {
                    let Some(end) = self.find(self.pos + 4, b"-->") else {
                        return self.fail("unterminated comment");
                    };
                    self.pos = end + 3;
                    return Ok(true);
                }
                let head = self.buf.get(self.pos + 2..self.pos + 9).unwrap_or(&[]);
                if head.eq_ignore_ascii_case(b"[CDATA[") {
                    return self.fail("CDATA not supported");
                }
                let Some(gt) = self.find(self.pos, b">") else {
                    return self.fail("unterminated DOCTYPE");
                };
                match self.find(self.pos, b"[") {
                    Some(bracket) if bracket < gt => {
                        let Some(end) = self.find(bracket, b"]") else {
                            return self.fail("unterminated DOCTYPE subset");
                        };
                        let Some(close) = self.find(end, b">") else {
                            return self.fail("unterminated DOCTYPE");
                        };
                        self.pos = close + 1;
                    }
                    _ => self.pos = gt + 1,
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Moves to the next child tag of an element; `None` at its close tag.
    fn next_child(&mut self, parent: &[u8]) -> Scan<Option<()>> {
        loop {
            if !self.next_tag()? {
                return self.fail(format!("unterminated <{}>", String::from_utf8_lossy(parent)));
            }
            if self.skip_prolog()? {
                continue;
            }
            if self.byte(self.pos + 1) == b'/' {
                self.expect_close(parent)?;
                return Ok(None);
            }
            return Ok(Some(()));
        }
    }

    fn run(mut self) -> Scan<Document> {
        if self.buf.starts_with(&[0xef, 0xbb, 0xbf]) {
            self.pos = 3;
        } else if self.buf.starts_with(&[0xff, 0xfe]) || self.buf.starts_with(&[0xfe, 0xff]) {
            return self.fail("UTF-16 document");
        }
        loop {
            if !self.next_tag()? {
                return self.fail("missing <nzb> root");
            }
            if !self.skip_prolog()? {
                break;
            }
        }
        let root = self.read_name()?;
        if root != "nzb" {
            return self.fail(format!("unexpected root <{root}>"));
        }
        let (_, closed) = self.read_attributes()?;
        if closed {
            return Ok(self.doc);
        }
        while self.next_child(b"nzb")?.is_some() {
            match self.read_name()?.as_str() {
                "head" => self.read_head()?,
                "file" => self.read_file()?,
                name => return self.fail(format!("unexpected <{name}> in <nzb>")),
            }
        }
        Ok(self.doc)
    }

    fn read_head(&mut self) -> Scan<()> {
        if self.read_attributes()?.1 {
            return Ok(());
        }
        while self.next_child(b"head")?.is_some() {
            let name = self.read_name()?;
            if name != "meta" {
                return self.fail(format!("unexpected <{name}> in <head>"));
            }
            let (attrs, closed) = self.read_attributes()?;
            let value = if closed {
                String::new()
            } else {
                self.read_leaf_text(b"meta")?
            };
            if let Some((_, kind)) = attrs.into_iter().find(|(n, v)| n == "type" && !v.is_empty())
            {
                match self.doc.meta.iter_mut().find(|(k, _)| *k == kind) {
                    Some(slot) => slot.1 = value,
                    None => self.doc.meta.push((kind, value)),
                }
            }
        }
        Ok(())
    }

    fn read_file(&mut self) -> Scan<()> {
        let (attrs, closed) = self.read_attributes()?;
        let attr = |name: &str| attrs.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone());
        let mut file = ScannedFile {
            subject: attr("subject").unwrap_or_default(),
            poster: attr("poster").filter(|p| !p.is_empty()),
            date: attr("date").and_then(|d| parse_int(&d)),
            groups: Vec::new(),
            segments: Vec::new(),
        };
        if !closed {
            while self.next_child(b"file")?.is_some() {
                // Some NZBs put <segment> straight under <file>.
                if self.match_name(b"segment") {
                    self.read_segment(&mut file)?;
                } else if self.match_name(b"segments") {
                    self.read_segments(&mut file)?;
                } else if self.match_name(b"groups") {
                    self.read_groups(&mut file)?;
                } else {
                    let name = self.read_name()?;
                    return self.fail(format!("unexpected <{name}> in <file>"));
                }
            }
        }
        self.doc.files.push(file);
        Ok(())
    }

    fn read_groups(&mut self, file: &mut ScannedFile) -> Scan<()> {
        if self.read_attributes()?.1 {
            return Ok(());
        }
        while self.next_child(b"groups")?.is_some() {
            let name = self.read_name()?;
            if name != "group" {
                return self.fail(format!("unexpected <{name}> in <groups>"));
            }
            let value = if self.read_attributes()?.1 {
                String::new()
            } else {
                self.read_leaf_text(b"group")?
            };
            if !value.is_empty() {
                file.groups.push(value);
            }
        }
        Ok(())
    }

    fn read_segments(&mut self, file: &mut ScannedFile) -> Scan<()> {
        if self.read_attributes()?.1 {
            return Ok(());
        }
        while self.next_child(b"segments")?.is_some() {
            if !self.match_name(b"segment") {
                let name = self.read_name()?;
                return self.fail(format!("unexpected <{name}> in <segments>"));
            }
            self.read_segment(file)?;
        }
        Ok(())
    }

    /// One `<segment ...>id</segment>`, its name already read.
    fn read_segment(&mut self, file: &mut ScannedFile) -> Scan<()> {
        let (mut number, mut bytes) = (0, 0);
        let closed = loop {
            if let Some(closed) = self.tag_end()? {
                break closed;
            }
            let ((ns, ne), (vs, ve)) = self.read_attribute()?;
            let name = &self.buf[ns..ne];
            if name.eq_ignore_ascii_case(b"bytes") {
                bytes = self.segment_number(vs, ve, "bytes")?;
            } else if name.eq_ignore_ascii_case(b"number") {
                number = self.segment_number(vs, ve, "number")?;
            }
        };
        if closed {
            return self.fail("segment missing message-id");
        }
        let id = self.read_message_id()?;
        if id.1 == 0 {
            return self.fail("segment missing message-id");
        }
        file.segments.push(ScannedSegment { id, number, bytes });
        Ok(())
    }

    fn segment_number(&self, start: usize, end: usize, name: &str) -> Scan<i64> {
        let raw = &self.buf[start..end];
        if !raw.is_empty() && raw.len() <= 15 && raw.iter().all(u8::is_ascii_digit) {
            return Ok(raw.iter().fold(0, |n, &c| n * 10 + (c - b'0') as i64));
        }
        let text = decode_entities(&self.text(start, end))?;
        match parse_int(&text) {
            Some(n) => Ok(n),
            None => self.fail(format!("invalid {name} attribute \"{text}\" on <segment>")),
        }
    }

    /// A segment's text with its angle brackets stripped, appended to the id arena.
    fn read_message_id(&mut self) -> Scan<(u32, u32)> {
        let start = self.pos;
        let Some(lt) = self.find(start, b"<") else {
            return self.fail("unterminated <segment>");
        };
        let raw = &self.buf[start..lt];
        let at = self.doc.ids.len() as u32;
        if raw.iter().all(|&c| c != b'&' && c < 0x80) {
            let mut s = 0;
            let mut e = raw.len();
            while s < e && (raw[s] == b' ' || (0x09..=0x0d).contains(&raw[s])) {
                s += 1;
            }
            while e > s && (raw[e - 1] == b' ' || (0x09..=0x0d).contains(&raw[e - 1])) {
                e -= 1;
            }
            if s < e && raw[s] == b'<' {
                s += 1;
            }
            if e > s && raw[e - 1] == b'>' {
                e -= 1;
            }
            // ASCII, so valid UTF-8.
            self.doc.ids.push_str(std::str::from_utf8(&raw[s..e]).expect("ascii"));
        } else {
            let decoded = decode_entities(&self.text(start, lt))?;
            let trimmed = decoded.trim_matches(is_js_space);
            let trimmed = trimmed.strip_prefix('<').unwrap_or(trimmed);
            let trimmed = trimmed.strip_suffix('>').unwrap_or(trimmed);
            self.doc.ids.push_str(trimmed);
        }
        self.pos = lt;
        self.expect_close(b"segment")?;
        Ok((at, self.doc.ids.len() as u32 - at))
    }
}

/// JavaScript's `parseInt(text, 10)`: optional space and sign, then leading digits.
fn parse_int(text: &str) -> Option<i64> {
    let t = text.trim_start_matches(is_js_space);
    let (negative, digits) = match t.as_bytes().first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    let len = digits.bytes().take_while(u8::is_ascii_digit).count();
    if len == 0 {
        return None;
    }
    let n = digits[..len]
        .bytes()
        .fold(0i64, |n, c| n.saturating_mul(10).saturating_add((c - b'0') as i64));
    Some(if negative { -n } else { n })
}

/// The five XML entities and numeric references; any other `&name;` is an error, and a
/// bare `&` stays as it is.
fn decode_entities(value: &str) -> Result<String, NzbError> {
    if !value.contains('&') {
        return Ok(value.to_string());
    }
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let body_len = entity_body(after);
        let Some(len) = body_len.filter(|&n| after.as_bytes().get(n) == Some(&b';')) else {
            out.push('&');
            rest = after;
            continue;
        };
        let body = &after[..len];
        let decoded = match body {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ if body.starts_with('#') => numeric_reference(&body[1..]),
            _ => None,
        };
        match decoded {
            Some(c) => out.push(c),
            None => return Err(NzbError(format!("unknown entity: &{body};"))),
        }
        rest = &after[len + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// The length of `#x?[0-9a-fA-F]+` or `[a-zA-Z]+` at the start of `s`, the shapes a
/// `&...;` reference may take.
fn entity_body(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let hex_run = |from: usize| {
        b.get(from..)
            .map_or(0, |r| r.iter().take_while(|c| c.is_ascii_hexdigit()).count())
    };
    let len = match b.first() {
        Some(b'#') if b.get(1) == Some(&b'x') && hex_run(2) > 0 => 2 + hex_run(2),
        Some(b'#') if hex_run(1) > 0 => 1 + hex_run(1),
        Some(b'#') => 0,
        _ => b.iter().take_while(|c| c.is_ascii_alphabetic()).count(),
    };
    (len > 0).then_some(len)
}

/// `#` and decimal digits (read as `parseInt` would), or `#x` and hex digits.
fn numeric_reference(digits: &str) -> Option<char> {
    let code = match digits.strip_prefix('x') {
        Some(hex) => hex.bytes().try_fold(0u32, |n, c| {
            let n = n * 16 + (c as char).to_digit(16)?;
            (n <= 0x10ffff).then_some(n)
        })?,
        None => u32::try_from(parse_int(digits)?).ok()?,
    };
    char::from_u32(code)
}
