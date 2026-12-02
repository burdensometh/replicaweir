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
}

impl PageRequest {
    pub fn new(point: Point, after: Option<Vec<u8>>, limit: usize) -> Result<Self> {
        if let Some(key) = &after {
            model::validate_key(key)?;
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
        })
    }

    pub fn point(&self) -> &Point {
        &self.point
    }

    pub(crate) fn describe(&self) -> String {
        let after = self.after.as_deref().map_or("-".into(), codec::hex);
        format!(
            "{}\n{after}\t{}\n",
            codec::point_fields(&self.point),
            self.limit
        )
    }

    pub(crate) fn decode(lines: &mut Lines<'_>) -> Result<Self> {
        let point = codec::tuple_point(lines.row()?)?;
        let [after, size] = lines.row()?;
        let after = if after == "-" {
            None
        } else {
            Some(codec::unhex(after)?)
        };
        Self::new(point, after, codec::number(size, "page rows")?)
    }

    pub fn read(&self, view: &model::Snapshot) -> Result<Page> {
        if self.point != view.point {
            return Err(Error::Conflict(format!(
                "page requires exactly {}",
                self.point
            )));
        }
        let lower = self
            .after
            .as_deref()
            .map_or(Bound::Unbounded, Bound::Excluded);
        let mut data = view
            .rows
            .range::<[u8], _>((lower, Bound::Unbounded))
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
    next: bool,
    buffer: VecDeque<Row>,
    digest: Digest,
    limit: usize,
}

impl Scan {
    fn new(client: Client, point: &Point, limit: usize) -> Self {
        Self {
            client,
            point: point.clone(),
            cursor: None,
            next: true,
            buffer: VecDeque::new(),
            digest: model::row_digest(&model::Rows::new()),
            limit,
        }
    }

    fn peek(&mut self) -> Result<Option<&Row>> {
        if self.buffer.is_empty() && self.next {
            let request = PageRequest::new(self.point.clone(), self.cursor.take(), self.limit)?;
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

    fn digest(&self) -> Digest {
        self.digest
    }
}

/// Page through every row at a fixed point on a source and return the row
/// count together with the canonical row digest. Used to prove that a child
/// fork base carries exactly the rows of the parent anchor it inherits.
pub fn row_digest_at(client: &Client, point: &Point) -> Result<(usize, Digest)> {
    let mut scan = Scan::new(*client, point, MAX_READ_ROWS);
    let mut count = 0;
    while scan.peek()?.is_some() {
        scan.consume();
        count += 1;
    }
    Ok((count, scan.digest()))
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
    let applied = replica.standby_status()?.applied;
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
    Ok(compare_pages(
        source, replica, &point, head.head, page_rows,
    )?)
}

fn compare_pages(
    source: Client,
    replica: Client,
    point: &Point,
    head: Point,
    limit: usize,
) -> Result<Comparison> {
    let mut left = Scan::new(source, point, limit);
    let mut right = Scan::new(replica, point, limit);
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
