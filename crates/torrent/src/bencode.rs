use crate::Error;

const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    Dict(Dict<'a>),
}

/// Entries in the order they were written, each with the bytes it was decoded from.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Dict<'a> {
    entries: Vec<(&'a [u8], Value<'a>, &'a [u8])>,
}

impl<'a> Value<'a> {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        match self {
            Value::Bytes(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&'a str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn as_list(&self) -> Option<&[Value<'a>]> {
        match self {
            Value::List(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_dict(&self) -> Option<&Dict<'a>> {
        match self {
            Value::Dict(v) => Some(v),
            _ => None,
        }
    }
}

impl<'a> Dict<'a> {
    pub fn get(&self, key: &str) -> Option<&Value<'a>> {
        self.entries
            .iter()
            .find(|e| e.0 == key.as_bytes())
            .map(|e| &e.1)
    }

    /// The value as it was encoded, for hashing an info dictionary.
    pub fn raw(&self, key: &str) -> Option<&'a [u8]> {
        self.entries
            .iter()
            .find(|e| e.0 == key.as_bytes())
            .map(|e| e.2)
    }

    pub fn int(&self, key: &str) -> Option<i64> {
        self.get(key)?.as_int()
    }

    pub fn bytes(&self, key: &str) -> Option<&'a [u8]> {
        self.get(key)?.as_bytes()
    }

    pub fn str(&self, key: &str) -> Option<&'a str> {
        self.get(key)?.as_str()
    }

    pub fn list(&self, key: &str) -> Option<&[Value<'a>]> {
        self.get(key)?.as_list()
    }

    pub fn dict(&self, key: &str) -> Option<&Dict<'a>> {
        self.get(key)?.as_dict()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&'a [u8], &Value<'a>)> {
        self.entries.iter().map(|e| (e.0, &e.1))
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Decodes one value that must span all of `data`.
pub fn decode(data: &[u8]) -> Result<Value<'_>, Error> {
    let (value, used) = decode_prefix(data)?;
    if used != data.len() {
        return Err(Error::Bencode("trailing data"));
    }
    Ok(value)
}

/// Decodes the value at the start of `data`, returning how many bytes it took.
pub fn decode_prefix(data: &[u8]) -> Result<(Value<'_>, usize), Error> {
    let mut parser = Parser { data, pos: 0 };
    let value = parser.value(0)?;
    Ok((value, parser.pos))
}

struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn value(&mut self, depth: usize) -> Result<Value<'a>, Error> {
        if depth > MAX_DEPTH {
            return Err(Error::Bencode("nested too deeply"));
        }
        match self.peek()? {
            b'i' => {
                self.pos += 1;
                let n = self.int_until(b'e')?;
                Ok(Value::Int(n))
            }
            b'l' => {
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.value(depth + 1)?);
                }
                self.pos += 1;
                Ok(Value::List(items))
            }
            b'd' => {
                self.pos += 1;
                let mut entries = Vec::new();
                while self.peek()? != b'e' {
                    let key = self.string()?;
                    let start = self.pos;
                    let value = self.value(depth + 1)?;
                    entries.push((key, value, &self.data[start..self.pos]));
                }
                self.pos += 1;
                Ok(Value::Dict(Dict { entries }))
            }
            b'0'..=b'9' => Ok(Value::Bytes(self.string()?)),
            _ => Err(Error::Bencode("unexpected byte")),
        }
    }

    fn peek(&self) -> Result<u8, Error> {
        self.data
            .get(self.pos)
            .copied()
            .ok_or(Error::Bencode("truncated"))
    }

    fn string(&mut self) -> Result<&'a [u8], Error> {
        if !self.peek()?.is_ascii_digit() {
            return Err(Error::Bencode("expected a string"));
        }
        let len = self.int_until(b':')?;
        let len = usize::try_from(len).map_err(|_| Error::Bencode("bad length"))?;
        let end = self
            .pos
            .checked_add(len)
            .filter(|end| *end <= self.data.len());
        let end = end.ok_or(Error::Bencode("truncated"))?;
        let s = &self.data[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn int_until(&mut self, stop: u8) -> Result<i64, Error> {
        let rest = &self.data[self.pos..];
        let len = rest
            .iter()
            .position(|b| *b == stop)
            .ok_or(Error::Bencode("truncated"))?;
        let digits = &rest[..len];
        let (negative, digits) = match digits.split_first() {
            Some((b'-', rest)) => (true, rest),
            _ => (false, digits),
        };
        if digits.is_empty() || digits.len() > 19 || !digits.iter().all(u8::is_ascii_digit) {
            return Err(Error::Bencode("bad integer"));
        }
        let mut n: i64 = 0;
        for d in digits {
            n = n
                .checked_mul(10)
                .and_then(|n| n.checked_add((d - b'0') as i64))
                .ok_or(Error::Bencode("integer overflow"))?;
        }
        self.pos += len + 1;
        Ok(if negative { -n } else { n })
    }
}

pub fn write_int(out: &mut Vec<u8>, v: i64) {
    out.push(b'i');
    out.extend_from_slice(v.to_string().as_bytes());
    out.push(b'e');
}

pub fn write_bytes(out: &mut Vec<u8>, v: &[u8]) {
    out.extend_from_slice(v.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(v);
}

/// Writes a dictionary; `f` must add keys in sorted order.
pub fn write_dict(out: &mut Vec<u8>, f: impl FnOnce(&mut DictWriter<'_>)) {
    out.push(b'd');
    f(&mut DictWriter { out });
    out.push(b'e');
}

pub fn write_list(out: &mut Vec<u8>, f: impl FnOnce(&mut ListWriter<'_>)) {
    out.push(b'l');
    f(&mut ListWriter { out });
    out.push(b'e');
}

pub struct DictWriter<'a> {
    out: &'a mut Vec<u8>,
}

impl DictWriter<'_> {
    pub fn int(&mut self, key: &str, v: i64) -> &mut Self {
        write_bytes(self.out, key.as_bytes());
        write_int(self.out, v);
        self
    }

    pub fn bytes(&mut self, key: impl AsRef<[u8]>, v: &[u8]) -> &mut Self {
        write_bytes(self.out, key.as_ref());
        write_bytes(self.out, v);
        self
    }

    pub fn dict(&mut self, key: &str, f: impl FnOnce(&mut DictWriter<'_>)) -> &mut Self {
        write_bytes(self.out, key.as_bytes());
        write_dict(self.out, f);
        self
    }

    pub fn list(&mut self, key: &str, f: impl FnOnce(&mut ListWriter<'_>)) -> &mut Self {
        write_bytes(self.out, key.as_bytes());
        write_list(self.out, f);
        self
    }

    /// A value that is already encoded.
    pub fn raw(&mut self, key: &str, encoded: &[u8]) -> &mut Self {
        write_bytes(self.out, key.as_bytes());
        self.out.extend_from_slice(encoded);
        self
    }
}

pub struct ListWriter<'a> {
    out: &'a mut Vec<u8>,
}

impl ListWriter<'_> {
    pub fn int(&mut self, v: i64) -> &mut Self {
        write_int(self.out, v);
        self
    }

    pub fn bytes(&mut self, v: &[u8]) -> &mut Self {
        write_bytes(self.out, v);
        self
    }

    pub fn dict(&mut self, f: impl FnOnce(&mut DictWriter<'_>)) -> &mut Self {
        write_dict(self.out, f);
        self
    }

    pub fn list(&mut self, f: impl FnOnce(&mut ListWriter<'_>)) -> &mut Self {
        write_list(self.out, f);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_nested_values() {
        let v = decode(b"d1:ai-42e1:bl3:xyzi0ee1:cd1:d0:ee").unwrap();
        let d = v.as_dict().unwrap();
        assert_eq!(d.int("a"), Some(-42));
        let list = d.list("b").unwrap();
        assert_eq!(list[0].as_bytes(), Some(&b"xyz"[..]));
        assert_eq!(list[1].as_int(), Some(0));
        assert_eq!(d.dict("c").unwrap().bytes("d"), Some(&b""[..]));
        assert_eq!(d.get("missing"), None);
    }

    #[test]
    fn keeps_raw_spans() {
        let data = b"d4:infod6:lengthi7ee4:name1:xe";
        let d = decode(data).unwrap();
        assert_eq!(
            d.as_dict().unwrap().raw("info"),
            Some(&b"d6:lengthi7ee"[..])
        );
    }

    #[test]
    fn prefix_reports_consumed_bytes() {
        let (v, used) = decode_prefix(b"d8:msg_typei1ee\x00\x01\x02").unwrap();
        assert_eq!(used, 15);
        assert_eq!(v.as_dict().unwrap().int("msg_type"), Some(1));
    }

    #[test]
    fn rejects_malformed_input() {
        for bad in [
            &b""[..],
            b"i12",
            b"ie",
            b"i-e",
            b"i1x2e",
            b"i99999999999999999999e",
            b"5:abc",
            b"l",
            b"di1ei2ee",
            b"x",
            b"i1ei2e",
        ] {
            assert!(
                decode(bad).is_err(),
                "{:?} should fail",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn limits_depth() {
        let deep = [vec![b'l'; 200], vec![b'e'; 200]].concat();
        assert_eq!(decode(&deep), Err(Error::Bencode("nested too deeply")));
        let ok = [vec![b'l'; 30], vec![b'e'; 30]].concat();
        assert!(decode(&ok).is_ok());
    }

    #[test]
    fn writes_what_it_reads() {
        let mut out = Vec::new();
        write_dict(&mut out, |d| {
            d.int("a", -1).bytes("b", b"hi").list("c", |l| {
                l.int(3).dict(|d| {
                    d.bytes("x", b"");
                });
            });
        });
        assert_eq!(out, b"d1:ai-1e1:b2:hi1:cli3ed1:x0:eee");
        let back = decode(&out).unwrap();
        assert_eq!(back.as_dict().unwrap().str("b"), Some("hi"));
    }
}
