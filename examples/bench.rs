use replicaweir::{
    Result,
    fault::Fault,
    inspect::{self, ArchiveKind},
    model::{Mutation, TimelineId},
    primary::Primary,
    seed,
    standby::{Coverage, Standby},
    timeline::FollowerId,
};
use std::{
    path::Path,
    time::{Duration, Instant},
};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = args.next().expect("usage: bench EMPTY_PARENT [BATCHES]");
    let batches = args
        .next()
        .map_or(128, |count| count.parse::<usize>().expect("batch count"));
    assert!((1..=1024).contains(&batches) && args.next().is_none());
    let root = Path::new(&root);
    let source = root.join("source");
    let replica = root.join("replica");
    let package = root.join("seed");
    Primary::create(&source, TimelineId::new("bench")?)?;
    let mut primary = Primary::open(&source)?;
    seed::write(&package, primary.snapshot(), 16)?;
    Standby::create(&replica, FollowerId::new("bench-read")?, &package, &Coverage::full())?;
    let mut standby = Standby::open(&replica)?;

    let mut samples = Vec::with_capacity(batches);
    for index in 0..batches {
        let key = format!("row-{index:06}").into_bytes();
        let value = vec![(index % 251) as u8; 256];
        let begin = Instant::now();
        let batch = primary.commit(vec![Mutation::Put(key.clone(), value.clone())])?;
        assert!(standby.receive(&batch)?);
        assert_eq!(standby.apply(1, &mut Fault::default())?, 1);
        assert_eq!(standby.snapshot().rows[&key], value);
        samples.push(begin.elapsed());
    }
    let expected = primary.snapshot().clone();
    assert_eq!(*standby.snapshot(), expected);
    drop(primary);
    drop(standby);

    let begin = Instant::now();
    let standby = Standby::open(&replica)?;
    let restart = begin.elapsed();
    let begin = Instant::now();
    let reconstructed = standby.snapshot_at(batches as u64)?;
    let replay = begin.elapsed();
    assert_eq!(reconstructed, expected);
    drop(standby);
    let begin = Instant::now();
    let report = inspect::verify_archive(ArchiveKind::Standby, &replica, None)?;
    let verify = begin.elapsed();
    assert_eq!(report.checked, batches as u64);
    assert_eq!(report.row_digest, expected.row_digest());
    samples.sort_unstable();
    println!(
        "batches={batches} rows={} payload_bytes_per_row=256 verified_records={} verified_bytes={}",
        expected.rows.len(),
        report.checked,
        report.encoded_bytes
    );
    println!(
        "commit_to_visible_p50_us={} commit_to_visible_p95_us={} restart_recovery_us={} historical_replay_us={} archive_verify_us={}",
        quantile(&samples, 50).as_micros(),
        quantile(&samples, 95).as_micros(),
        restart.as_micros(),
        replay.as_micros(),
        verify.as_micros()
    );
    Ok(())
}

fn quantile(samples: &[Duration], percentile: usize) -> Duration {
    samples[(samples.len() * percentile).div_ceil(100) - 1]
}
