use crate::{Error, Result};

pub const MAX_FRAME: usize = 32 * 1024 * 1024;
const SEED: u64 = 0xcbf29ce484222325;
const PRIME: u64 = 0x100000001b3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Digest(pub u64);

impl std::fmt::Display for Digest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

pub fn digest(bytes: &[u8]) -> Digest {
    extend(Digest(SEED), bytes)
}

pub fn extend(previous: Digest, bytes: &[u8]) -> Digest {
    Digest(bytes.iter().fold(previous.0, |value, byte| {
        (value ^ u64::from(*byte)).wrapping_mul(PRIME)
    }))
}

pub fn parse_digest(token: &str) -> Result<Digest> {
    if token.len() != 16 || !token.bytes().all(is_hex) {
        return Err(Error::Corrupt(format!("invalid digest {token:?}")));
    }
    u64::from_str_radix(token, 16)
        .map(Digest)
        .map_err(|_| Error::Corrupt("invalid digest".into()))
}

fn is_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(DIGITS[(byte >> 4) as usize]));
        out.push(char::from(DIGITS[(byte & 15) as usize]));
    }
    out
}

pub fn unhex(text: &str) -> Result<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.bytes().all(is_hex) {
        return Err(Error::Corrupt("invalid hexadecimal bytes".into()));
    }
    let nibble = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
    Ok(text
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| (nibble(pair[0]) << 4) | nibble(pair[1]))
        .collect())
}

pub fn seal(payload: &str) -> Vec<u8> {
    let mut result = payload.as_bytes().to_vec();
    result.extend_from_slice(format!("checksum\t{}\n", digest(payload.as_bytes())).as_bytes());
    result
}

pub fn open(data: &[u8]) -> Result<&str> {
    let text =
        std::str::from_utf8(data).map_err(|_| Error::Corrupt("record is not UTF-8".into()))?;
    let text = text
        .strip_suffix('\n')
        .ok_or_else(|| Error::Corrupt("record has no checksum terminator".into()))?;
    let (body, trailer) = text
        .rsplit_once('\n')
        .ok_or_else(|| Error::Corrupt("record has no checksum line".into()))?;
    let expected = trailer
        .strip_prefix("checksum\t")
        .ok_or_else(|| Error::Corrupt("record has no checksum label".into()))?;
    let payload = &text[..body.len() + 1];
    if digest(payload.as_bytes()) != parse_digest(expected)? {
        return Err(Error::Corrupt("checksum mismatch".into()));
    }
    Ok(payload)
}

pub struct Lines<'a> {
    lines: std::str::Lines<'a>,
}

impl<'a> Lines<'a> {
    pub fn new(data: &'a [u8]) -> Result<Self> {
        Ok(Self {
            lines: open(data)?.lines(),
        })
    }

    pub fn take(&mut self) -> Result<&'a str> {
        self.lines
            .next()
            .ok_or_else(|| Error::Corrupt("unexpected end of record".into()))
    }

    pub fn next_optional(&mut self) -> Option<&'a str> {
        self.lines.next()
    }

    pub fn row<const N: usize>(&mut self) -> Result<[&'a str; N]> {
        fields(self.take()?)
    }

    pub fn tag(&mut self, expected: &str) -> Result<()> {
        let tag = self.take()?;
        if tag != expected {
            return Err(Error::Corrupt(format!("expected {expected}, found {tag}")));
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        if self.lines.next().is_some() {
            return Err(Error::Corrupt("unexpected trailing record".into()));
        }
        Ok(())
    }
}

pub fn fields<const N: usize>(line: &str) -> Result<[&str; N]> {
    let mut fields = line.split('\t');
    let mut result = [""; N];
    for field in &mut result {
        *field = fields
            .next()
            .ok_or_else(|| Error::Corrupt("too few record fields".into()))?;
    }
    if fields.next().is_some() {
        return Err(Error::Corrupt("too many record fields".into()));
    }
    Ok(result)
}

pub fn number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Corrupt(format!("invalid {name}: {text:?}")));
    }
    text.parse()
        .map_err(|_| Error::Corrupt(format!("invalid {name}: {text:?}")))
}

pub fn tuple_point(fields: [&str; 3]) -> Result<crate::model::Point> {
    use crate::model::{Point, TimelineId};
    Ok(Point {
        timeline: TimelineId::new(fields[0])?,
        lsn: number(fields[1], "LSN")?,
        chain: parse_digest(fields[2])?,
    })
}

pub fn point_fields(point: &crate::model::Point) -> String {
    format!("{}\t{}\t{}", point.timeline, point.lsn, point.chain)
}
