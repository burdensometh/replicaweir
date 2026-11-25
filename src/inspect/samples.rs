use crate::{
    Error, Result, codec,
    inspect::{Latency, latency},
    model::Point,
    primary::Primary,
};
use std::{fmt, io::BufRead};

const MAX_SAMPLES: usize = 100_000;
const MAX_SAMPLE_LINE: usize = 512;
const HEADER: &str = "RW-LATENCY-SAMPLES-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
    pub point: Point,
    pub readable_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribution {
    pub sample: Sample,
    pub status: AttributionStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttributionStatus {
    Measured(Latency),
    NotInRetainedLog,
    WrongTimeline,
    DifferentHistory,
}

impl fmt::Display for Attribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "point={} applied_ms={} latency=",
            self.sample.point, self.sample.readable_ms
        )?;
        match &self.status {
            AttributionStatus::Measured(latency) => latency.fmt(f),
            AttributionStatus::NotInRetainedLog => f.write_str("unavailable"),
            AttributionStatus::WrongTimeline => f.write_str("wrong-timeline"),
            AttributionStatus::DifferentHistory => f.write_str("different-history"),
        }
    }
}

pub fn parse_samples(reader: &mut impl BufRead) -> Result<Vec<Sample>> {
    let mut raw = Vec::new();
    let header = read_line(reader, &mut raw)?
        .ok_or_else(|| Error::Invalid("latency sample file is empty".into()))?;
    if header != HEADER {
        return Err(Error::Invalid(
            "latency sample file has the wrong header".into(),
        ));
    }
    let mut result = Vec::new();
    while let Some(line) = read_line(reader, &mut raw)? {
        if result.len() == MAX_SAMPLES {
            return Err(Error::Invalid("latency sample count exceeds limit".into()));
        }
        let [timeline, lsn, chain, clock] = codec::fields(line)?;
        result.push(Sample {
            point: codec::tuple_point([timeline, lsn, chain])?,
            readable_ms: codec::number(clock, "sample readable time")?,
        });
    }
    Ok(result)
}

fn read_line<'a>(reader: &mut impl BufRead, line: &'a mut Vec<u8>) -> Result<Option<&'a str>> {
    use std::io::Read;
    line.clear();
    if reader
        .take(MAX_SAMPLE_LINE as u64 + 1)
        .read_until(b'\n', line)?
        == 0
    {
        return Ok(None);
    }
    if line.len() > MAX_SAMPLE_LINE {
        return Err(Error::Invalid("latency sample line exceeds limit".into()));
    }
    let line = std::str::from_utf8(line)
        .map_err(|_| Error::Corrupt("latency sample is not UTF-8".into()))?;
    Ok(Some(line.trim_end_matches(['\r', '\n'])))
}

pub fn attribute(source: &Primary, samples: Vec<Sample>) -> Result<Vec<Attribution>> {
    let status = source.status();
    samples
        .into_iter()
        .map(|sample| {
            let point = &sample.point;
            let reason = if point.timeline != status.head.timeline {
                AttributionStatus::WrongTimeline
            } else if !(status.base.lsn..=status.head.lsn).contains(&point.lsn) {
                AttributionStatus::NotInRetainedLog
            } else if source.point(point.lsn)? != point {
                AttributionStatus::DifferentHistory
            } else if point.lsn == status.base.lsn {
                AttributionStatus::Measured(Latency::SeedOrBase)
            } else {
                let batch = source.batch(point.lsn)?;
                AttributionStatus::Measured(latency(batch.committed_ms, sample.readable_ms))
            };
            Ok(Attribution {
                sample,
                status: reason,
            })
        })
        .collect()
}

pub fn sample_record(point: &Point, readable_ms: u64) -> String {
    format!("{}\t{readable_ms}", codec::point_fields(point))
}
