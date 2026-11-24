const LINE: usize = 128;

/// One yEnc part as an NNTP body: header lines, encoded data in 128-byte lines and the
/// `=yend` trailer, each ending CRLF. Leading dots are escaped, so no dot-stuffing is
/// needed.
pub struct Part<'a> {
    pub name: &'a str,
    pub number: usize,
    pub total: usize,
    pub file_size: u64,
    /// Offset of `data` in the file.
    pub begin: u64,
    pub data: &'a [u8],
}

pub fn encode(part: &Part) -> Vec<u8> {
    let mut out = Vec::with_capacity(part.data.len() * 103 / 100 + 256);
    out.extend_from_slice(
        format!(
            "=ybegin part={} total={} line={LINE} size={} name={}\r\n=ypart begin={} end={}\r\n",
            part.number,
            part.total,
            part.file_size,
            part.name,
            part.begin + 1,
            part.begin + part.data.len() as u64,
        )
        .as_bytes(),
    );
    let mut column = 0;
    for (i, &byte) in part.data.iter().enumerate() {
        let e = byte.wrapping_add(42);
        let last = i + 1 == part.data.len() || column + 1 >= LINE;
        let escape = matches!(e, 0x00 | b'\n' | b'\r' | b'=')
            || (matches!(e, b'\t' | b' ') && (column == 0 || last))
            || (e == b'.' && column == 0);
        if escape {
            out.push(b'=');
            out.push(e.wrapping_add(64));
            column += 2;
        } else {
            out.push(e);
            column += 1;
        }
        if column >= LINE {
            out.extend_from_slice(b"\r\n");
            column = 0;
        }
    }
    if column > 0 {
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(
        format!(
            "=yend size={} part={} pcrc32={:08x}\r\n",
            part.data.len(),
            part.number,
            crc32fast::hash(part.data)
        )
        .as_bytes(),
    );
    out
}
