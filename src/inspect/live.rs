use crate::{
    Error, Result,
    codec::{self, Digest, Lines},
    inspect::{Comparison, MAX_READ_ROWS},
    model::{self, Point},
    transport::Client,
};
use std::{cmp::Ordering, collections::VecDeque, fmt::Write, ops::Bound};

const MIN_BUFFER: usize = 1;

#[derive(Debug, Clone)]
pub struct PageRequest {
    point: Point,
    after: Option<Vec<u8>>,
    limit: usize,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl PageRequest {
    pub fn new(point: Point, after: Option<Vec<u8>>, limit: usize) -> Result<Self> {
        Self::bounded(point, after, limit, None, None)
    }

    /// Build a page request restricted to the inclusive `lower..=upper`
    /// interval. Range-limited reconciliation passes the standby's fixed
    /// coverage so both scans page over exactly the materialized keys.
    pub fn bounded(
        point: Point,
        after: Option<Vec<u8>>,
        limit: usize,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
    ) -> Result<Self> {
        if let Some(key) = &after {
            model::validate_key(key)?;
        }
        if let Some(key) = &lower {
            model::validate_key(key)?;
        }
        if let Some(key) = &upper {
            model::validate_key(key)?;
        }
        if let (Some(low), Some(high)) = (&lower, &upper)
            && low > high
        {
            return Err(Error::Invalid(
                "page lower bound exceeds its upper bound".into(),
            ));
        }
        if !(MIN_BUFFER..=MAX_READ_ROWS).contains(&limit) {
            return Err(Error::Invalid(format!(
                "page limit must be {MIN_BUFFER}..={MAX_READ_ROWS}"
            )));
        }
        Ok(Self {
            point,
            after,
            limit,
            lower,
            upper,
        })
    }

    pub fn point(&self) -> &Point {
        &self.point
    }

    pub fn after(&self) -> Option<&Vec<u8>> {
        self.after.as_ref()
    }

    pub fn lower(&self) -> Option<&Vec<u8>> {
        self.lower.as_ref()
    }

    pub fn upper(&self) -> Option<&Vec<u8>> {
        self.upper.as_ref()
    }

    pub(crate) fn describe(&self) -> String {
        let after = self.after.as_deref().map_or("-".into(), codec::hex);
        let lower = self.lower.as_deref().map_or("-".into(), codec::hex);
        let upper = self.upper.as_deref().map_or("-".into(), codec::hex);
        format!(
            "{}\n{after}\t{}\t{lower}\t{upper}\n",
            codec::point_fields(&self.point),
            self.limit
        )
    }

    pub(crate) fn decode(lines: &mut Lines<'_>) -> Result<Self> {
        let point = codec::tuple_point(lines.row()?)?;
        let [after, size, low, high] = lines.row()?;
        let after = if after == "-" {
            None
        } else {
            Some(codec::unhex(after)?)
        };
        let lower = if low == "-" {
            None
        } else {
            Some(codec::unhex(low)?)
        };
        let upper = if high == "-" {
            None
        } else {
            Some(codec::unhex(high)?)
        };
        Self::bounded(
            point,
            after,
            codec::number(size, "page rows")?,
            lower,
            upper,
        )
    }

    pub fn read(&self, view: &model::Snapshot) -> Result<Page> {
        self.read_bounded(view, self.lower.as_deref(), self.upper.as_deref())
    }

    /// Like `read`, but never returns keys outside `lower..=upper`. Range
    /// reconciliation sets both bounds to the standby coverage so paging on
    /// either side stays inside the materialized interval.
    pub fn read_bounded(
        &self,
        view: &model::Snapshot,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<Page> {
        if self.point != view.point {
            return Err(Error::Conflict(format!(
                "page requires exactly {}",
                self.point
            )));
        }
        let start = self.after.as_deref().map_or(
            lower.map_or(Bound::Unbounded, Bound::Included),
            Bound::Excluded,
        );
        let end = upper.map_or(Bound::Unbounded, Bound::Included);
        let mut data = view
            .rows
            .range::<[u8], _>((start, end))
            .take(self.limit + 1)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        let more = data.len() > self.limit;
        if more {
            data.pop();
        }
        Ok(Page {
            point: self.point.clone(),
            more,
            data,
        })
    }
}

type Row = (Vec<u8>, Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub point: Point,
    pub more: bool,
    pub data: Vec<Row>,
}

impl Page {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = format!(
            "RW-PAGE-v1\n{}\n{}\t{}\n",
            codec::point_fields(&self.point),
            self.data.len(),
            u8::from(self.more)
        );
        for (key, value) in &self.data {
            writeln!(out, "{}\t{}", codec::hex(key), codec::hex(value)).expect("writing to string");
        }
        codec::seal(&out)
    }

    pub(crate) fn decode(bytes: &[u8], request: &PageRequest) -> Result<Self> {
        let mut lines = Lines::new(bytes)?;
        lines.tag("RW-PAGE-v1")?;
        let point = codec::tuple_point(lines.row()?)?;
        if point != request.point {
            return Err(Error::Corrupt(
                "page point differs from fixed request".into(),
            ));
        }
        let [size, more] = lines.row()?;
        let size: usize = codec::number(size, "page rows")?;
        let more = match more {
            "0" => false,
            "1" => true,
            _ => return Err(Error::Corrupt("invalid page continuation flag".into())),
        };
        if size > request.limit || (more && size != request.limit) {
            return Err(Error::Corrupt("page contains invalid row count".into()));
        }
        let mut data = Vec::<Row>::with_capacity(size);
        for _ in 0..size {
            let [key, value] = lines.row()?;
            let key = codec::unhex(key)?;
            let value = codec::unhex(value)?;
            model::validate_key(&key)?;
            model::validate_value(&value)?;
            let lower = data.last().map(|(key, _)| key).or(request.after.as_ref());
            if lower.is_some_and(|bound| bound >= &key) {
                return Err(Error::Corrupt(
                    "page is not strictly beyond its cursor".into(),
                ));
            }
            data.push((key, value));
        }
        lines.finish()?;
        Ok(Self { point, more, data })
    }
}

struct Scan {
    client: Client,
    point: Point,
    cursor: Option<Vec<u8>>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    next: bool,
    buffer: VecDeque<Row>,
    digest: Digest,
    limit: usize,
}

impl Scan {
    fn bounded(
        client: Client,
        point: &Point,
        limit: usize,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
    ) -> Self {
        Self {
            client,
            point: point.clone(),
            cursor: None,
            lower,
            upper,
            next: true,
            buffer: VecDeque::new(),
            digest: model::row_digest(&model::Rows::new()),
            limit,
        }
    }

    fn peek(&mut self) -> Result<Option<&Row>> {
        if self.buffer.is_empty() && self.next {
            let request = PageRequest::bounded(
                self.point.clone(),
                self.cursor.take(),
                self.limit,
                self.lower.clone(),
                self.upper.clone(),
            )?;
            let page = self.client.page(&request)?;
            self.next = page.more;
            self.cursor = page.data.last().map(|(key, _)| key.clone());
            self.buffer = page.data.into();
        }
        Ok(self.buffer.front())
    }

    fn consume(&mut self) -> Row {
        let row = self
            .buffer
            .pop_front()
            .expect("consumes a row selected by peek");
        self.digest = model::extend_row_digest(self.digest, &row.0, &row.1);
        row
    }
}

#[derive(Default)]
struct Difference {
    changed: usize,
    left_only: usize,
    right_only: usize,
    keys: Vec<Vec<u8>>,
}

impl Difference {
    fn example(&mut self, key: Vec<u8>) {
        if self.keys.len() < 16 {
            self.keys.push(key);
        }
    }

    fn finish(self, point: Point, source: Point, left: Digest, right: Digest) -> Comparison {
        Comparison::Compared {
            at: point,
            source_head: source,
            source_digest: left,
            replica_digest: right,
            changed: self.changed,
            only_source: self.left_only,
            only_replica: self.right_only,
            examples: self.keys,
        }
    }
}

pub fn compare_live(source: Client, replica: Client, page_rows: usize) -> Result<Comparison> {
    if !(MIN_BUFFER..=MAX_READ_ROWS).contains(&page_rows) {
        return Err(Error::Invalid("page rows out of range".into()));
    }
    let status = replica.standby_status()?;
    let applied = status.applied;
    let head = source.primary_status()?;
    let incomparable = |reason| Comparison::Incomparable {
        reason,
        source: head.head.clone(),
        replica: applied.clone(),
    };
    if applied.timeline != head.head.timeline {
        return Ok(incomparable("different-timelines".into()));
    }
    if !(head.base.lsn..=head.head.lsn).contains(&applied.lsn) {
        return Ok(incomparable("source-cannot-verify-applied-point".into()));
    }
    let point = source.point(applied.lsn)?;
    if point != applied {
        return Ok(incomparable("different-history-at-applied-point".into()));
    }
    // Learn the standby's fixed coverage so both scans page over exactly the
    // interval the replica promised to materialize. A full standby reports no
    // bounds and both scans stay unbounded, preserving the original behavior.
    let coverage = replica.coverage()?;
    Ok(compare_pages(
        source,
        replica,
        &point,
        head.head,
        page_rows,
        coverage.lower,
        coverage.upper,
    )?)
}

fn compare_pages(
    source: Client,
    replica: Client,
    point: &Point,
    head: Point,
    limit: usize,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
) -> Result<Comparison> {
    let mut left = Scan::bounded(source, point, limit, lower.clone(), upper.clone());
    let mut right = Scan::bounded(replica, point, limit, lower, upper);
    let mut diff = Difference::default();
    loop {
        let order = match (left.peek()?, right.peek()?) {
            (Some((left, _)), Some((right, _))) => left.cmp(right),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => break,
        };
        match order {
            Ordering::Less => {
                diff.left_only += 1;
                diff.example(left.consume().0);
            }
            Ordering::Greater => {
                diff.right_only += 1;
                diff.example(right.consume().0);
            }
            Ordering::Equal => {
                let (key, left_value) = left.consume();
                let (_, right_value) = right.consume();
                if left_value != right_value {
                    diff.changed += 1;
                    diff.example(key);
                }
            }
        }
    }
    Ok(diff.finish(point.clone(), head, left.digest, right.digest))
}
