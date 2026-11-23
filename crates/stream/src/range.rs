/// What a request's `Range` header asks of a file of `length` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Range {
    /// No usable range: the whole file.
    Whole,
    /// Inclusive byte positions.
    Part {
        start: u64,
        end: u64,
    },
    Unsatisfiable,
}

impl Range {
    /// Only the first range of a list is served; players ask for one.
    pub fn parse(header: Option<&str>, length: u64) -> Range {
        let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else {
            return Range::Whole;
        };
        let first = spec.split(',').next().unwrap_or("").trim();
        let Some((from, to)) = first.split_once('-') else {
            return Range::Whole;
        };
        let (from, to) = (from.trim(), to.trim());
        if from.is_empty() {
            return match to.parse::<u64>() {
                Ok(n) if n > 0 && length > 0 => Range::Part {
                    start: length.saturating_sub(n),
                    end: length - 1,
                },
                Ok(_) => Range::Unsatisfiable,
                Err(_) => Range::Whole,
            };
        }
        let Ok(start) = from.parse::<u64>() else {
            return Range::Whole;
        };
        if start >= length {
            return Range::Unsatisfiable;
        }
        let end = match to {
            "" => length - 1,
            to => match to.parse::<u64>() {
                Ok(end) if end >= start => end.min(length - 1),
                _ => return Range::Whole,
            },
        };
        Range::Part { start, end }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_every_form() {
        let r = |h: &str| Range::parse(Some(h), 1000);
        assert_eq!(r("bytes=0-"), Range::Part { start: 0, end: 999 });
        assert_eq!(
            r("bytes=100-199"),
            Range::Part {
                start: 100,
                end: 199
            }
        );
        assert_eq!(
            r("bytes=900-5000"),
            Range::Part {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            r("bytes=-100"),
            Range::Part {
                start: 900,
                end: 999
            }
        );
        assert_eq!(r("bytes=-5000"), Range::Part { start: 0, end: 999 });
        assert_eq!(r("bytes=10-20, 30-40"), Range::Part { start: 10, end: 20 });
        assert_eq!(r("bytes=1000-"), Range::Unsatisfiable);
        assert_eq!(r("bytes=-0"), Range::Unsatisfiable);
        assert_eq!(r("bytes=20-10"), Range::Whole);
        assert_eq!(r("items=0-1"), Range::Whole);
        assert_eq!(Range::parse(None, 1000), Range::Whole);
    }
}
