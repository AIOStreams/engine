/// What a `=ybegin` line says.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Begin {
    pub part: Option<u32>,
    pub total: Option<u32>,
    /// The whole file's size, which some posters get wrong.
    pub size: Option<u64>,
    pub name: Option<String>,
}

impl Begin {
    /// `line` without its line break, starting `=ybegin `.
    pub fn parse(line: &[u8]) -> Begin {
        let (attrs, name) = split_name(&line[b"=ybegin".len()..]);
        Begin {
            part: number(attrs, b"part"),
            total: number(attrs, b"total"),
            size: number(attrs, b"size"),
            name: name.map(text),
        }
    }
}

/// The `[begin, end)` byte range a `=ypart` line gives (1-based and inclusive on the line).
pub fn part_range(line: &[u8]) -> Option<(u64, u64)> {
    let attrs = &line[b"=ypart".len()..];
    let begin: u64 = number(attrs, b"begin")?;
    let end: u64 = number(attrs, b"end")?;
    Some((begin.checked_sub(1)?, end))
}

/// What a `=yend` line says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct End {
    pub size: Option<u64>,
    pub part_crc: Option<u32>,
    pub crc: Option<u32>,
}

impl End {
    pub fn parse(line: &[u8]) -> End {
        let attrs = &line[b"=yend".len()..];
        End {
            size: number(attrs, b"size"),
            part_crc: hex(attrs, b"pcrc32"),
            crc: hex(attrs, b"crc32"),
        }
    }
}

/// The attributes before `name=`, and the name: the rest of the line, spaces and all.
fn split_name(attrs: &[u8]) -> (&[u8], Option<&[u8]>) {
    let mut at = 0;
    while let Some(i) = find(&attrs[at..], b"name=") {
        let start = at + i;
        if start == 0 || attrs[start - 1].is_ascii_whitespace() {
            return (&attrs[..start], Some(&attrs[start + 5..]));
        }
        at = start + 5;
    }
    (attrs, None)
}

/// The value of `key=` where it starts a word.
fn value<'a>(attrs: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    let mut at = 0;
    while let Some(i) = find(&attrs[at..], key) {
        let start = at + i;
        let after = start + key.len();
        if (start == 0 || attrs[start - 1].is_ascii_whitespace()) && attrs.get(after) == Some(&b'=')
        {
            return Some(&attrs[after + 1..]);
        }
        at = after;
    }
    None
}

/// The leading decimal digits of `key=`'s value.
fn number<T: std::str::FromStr>(attrs: &[u8], key: &[u8]) -> Option<T> {
    let v = value(attrs, key)?;
    let digits = v.iter().take_while(|b| b.is_ascii_digit()).count();
    std::str::from_utf8(&v[..digits]).ok()?.parse().ok()
}

/// Up to 8 leading hex digits of `key=`'s value, read as a number since some posters
/// drop leading zeros.
fn hex(attrs: &[u8], key: &[u8]) -> Option<u32> {
    let v = value(attrs, key)?;
    let digits = v.iter().take(8).take_while(|b| b.is_ascii_hexdigit()).count();
    u32::from_str_radix(std::str::from_utf8(&v[..digits]).ok()?, 16).ok()
}

/// UTF-8 when it is, else Latin-1.
fn text(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => bytes.iter().map(|&b| b as char).collect(),
    }
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}
