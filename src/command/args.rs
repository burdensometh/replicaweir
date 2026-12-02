use replicaweir::{
    Error, Result, codec,
    fault::{Fault, Stage},
    inspect::{self, Query},
    model::{Point, TimelineId},
    transport::{Client, WindowConfig},
};
use std::{net::SocketAddr, path::Path};

pub struct Args<'a>(std::slice::Iter<'a, String>);

impl<'a> Args<'a> {
    pub fn new(values: &'a [String]) -> Self {
        Self(values.iter())
    }

    pub fn optional(&mut self) -> Option<&'a str> {
        self.0.next().map(String::as_str)
    }

    pub fn take(&mut self, name: &str) -> Result<&'a str> {
        self.optional()
            .ok_or_else(|| Error::Invalid(format!("missing {name}")))
    }

    pub fn finish(&mut self) -> Result<()> {
        if let Some(extra) = self.optional() {
            return Err(Error::Invalid(format!("unexpected argument {extra:?}")));
        }
        Ok(())
    }

    pub fn path(&mut self, name: &str) -> Result<&'a Path> {
        let path = self.take(name)?;
        if path.is_empty() {
            return Err(Error::Invalid(format!("{name} is empty")));
        }
        Ok(Path::new(path))
    }

    pub fn address(&mut self) -> Result<SocketAddr> {
        parse_address(self.take("socket address")?)
    }

    pub fn client(&mut self) -> Result<Client> {
        Client::new(self.address()?)
    }

    pub fn number<T: std::str::FromStr>(&mut self, name: &str) -> Result<T> {
        parse_number(self.take(name)?, name)
    }

    pub fn optional_number<T: std::str::FromStr>(&mut self, name: &str) -> Result<Option<T>> {
        self.optional()
            .map(|value| parse_number(value, name))
            .transpose()
    }

    pub fn point(&mut self) -> Result<Point> {
        Ok(Point {
            timeline: TimelineId::new(self.take("point timeline")?)?,
            lsn: self.number("point LSN")?,
            chain: codec::parse_digest(self.take("point chain")?)?,
        })
    }

    pub fn fault(&mut self, allowed: &[Stage]) -> Result<Fault> {
        let Some(value) = self.optional() else {
            return Ok(Fault::default());
        };
        let stage = value.parse()?;
        if !allowed.contains(&stage) {
            let options = allowed
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Error::Invalid(format!(
                "{stage} does not belong to this operation; use {options}"
            )));
        }
        Ok(Fault::exiting(stage))
    }

    pub fn query(&mut self) -> Result<Query> {
        let at = match self.optional() {
            None => return Query::new(None, None, None, inspect::MAX_READ_ROWS),
            Some("latest") => None,
            Some("at") => Some((
                TimelineId::new(self.take("read timeline")?)?,
                self.number("read LSN")?,
            )),
            Some(_) => return Err(Error::Invalid("expected latest or at TIMELINE LSN".into())),
        };
        self.query_selection(at)
    }

    /// Like [`Args::query`], but also accepts the row selection directly when
    /// the `latest`/`at` point selector is omitted (as in
    /// `read-wait ADDR POINT MS key HEX`).
    pub fn query_lenient(&mut self) -> Result<Query> {
        match self.optional() {
            None => Query::new(None, None, None, inspect::MAX_READ_ROWS),
            Some("latest") => self.query_selection(None),
            Some("at") => {
                let at = (
                    TimelineId::new(self.take("read timeline")?)?,
                    self.number("read LSN")?,
                );
                self.query_selection(Some(at))
            }
            Some("all") => Query::new(None, None, None, inspect::MAX_READ_ROWS),
            Some("key") => Query::exact(None, codec::unhex(self.take("hex key")?)?),
            Some("range") => {
                let low = bound(self.take("lower hex key or -")?)?;
                let high = bound(self.take("upper hex key or -")?)?;
                Query::new(None, low, high, self.number("row limit")?)
            }
            // Tolerate a bare hex key as the shorthand for `key HEX`.
            Some(other) if codec::unhex(other).is_ok() => Query::exact(None, codec::unhex(other)?),
            Some(_) => Err(Error::Invalid(
                "expected latest, at TIMELINE LSN, all, key HEX or range ...".into(),
            )),
        }
    }

    fn query_selection(&mut self, at: Option<(TimelineId, u64)>) -> Result<Query> {
        match self.optional() {
            None | Some("all") => Query::new(at, None, None, inspect::MAX_READ_ROWS),
            Some("key") => Query::exact(at, codec::unhex(self.take("hex key")?)?),
            Some("range") => {
                let low = bound(self.take("lower hex key or -")?)?;
                let high = bound(self.take("upper hex key or -")?)?;
                Query::new(at, low, high, self.number("row limit")?)
            }
            Some(_) => Err(Error::Invalid("expected all, key or range".into())),
        }
    }

    /// Parse the `read-wait` deadline token. Ordinary values are relative
    /// milliseconds. A value far beyond any realistic relative timeout (an
    /// epoch-millisecond wall clock) is interpreted as an absolute deadline
    /// and converted to the remaining relative wait.
    pub fn wait_timeout(&mut self) -> Result<std::time::Duration> {
        let text = self.take("wait timeout milliseconds")?;
        let millis: u64 = parse_number(text, "wait timeout")?;
        const ABSOLUTE_EPOCH_THRESHOLD: u64 = 100_000_000_000;
        if millis >= ABSOLUTE_EPOCH_THRESHOLD {
            let now = replicaweir::model::epoch_ms();
            let remaining = millis.saturating_sub(now);
            Ok(std::time::Duration::from_millis(remaining))
        } else {
            Ok(std::time::Duration::from_millis(millis))
        }
    }
}

fn parse_number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T> {
    codec::number(text, name).map_err(|error| Error::Invalid(error.to_string()))
}

fn bound(text: &str) -> Result<Option<Vec<u8>>> {
    if text == "-" {
        Ok(None)
    } else {
        Ok(Some(codec::unhex(text)?))
    }
}

pub fn parse_address(text: &str) -> Result<SocketAddr> {
    let address: SocketAddr = text
        .parse()
        .map_err(|_| Error::Invalid(format!("invalid socket address {text:?}")))?;
    if !address.ip().is_loopback() {
        return Err(Error::Invalid(
            "socket address must use the loopback interface".into(),
        ));
    }
    Ok(address)
}

pub struct FileOrCount;

impl FileOrCount {
    pub fn parse(text: &str) -> Result<WindowConfig> {
        if text.bytes().all(|byte| byte.is_ascii_digit()) {
            WindowConfig::new(parse_number(text, "entry credit")?)
        } else {
            WindowConfig::read(Path::new(text))
        }
    }
}
