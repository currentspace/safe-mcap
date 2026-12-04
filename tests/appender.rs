//! The bounded appender: admission, milestones, units, rotation, finish.

mod common;

use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    thread,
    time::Duration,
};

use common::*;
use safe_mcap::{
    Appender, IndexedReader, MessageHeader, Order, Query, ReadOptions, Summary, WriteOptions,
    appender::{AppenderOptions, Channels, DirSegments, Entry, RejectReason, Segments},
    io::{MemSource, Sink},
};

/// What a test can observe and control about the storage under an appender.
#[derive(Default)]
struct Probe {
    /// Bytes of each segment, as written.
    files: Mutex<BTreeMap<u64, Vec<u8>>>,
    writes: AtomicU64,
    sink_syncs: AtomicU64,
    barriers: AtomicU64,
    sealed: AtomicU64,
    /// While true, writes wait.
    stalled: Mutex<bool>,
    resume: Condvar,
    /// Writes fail once this many bytes have been written in total.
    fail_after: AtomicU64,
    written: AtomicU64,
}

impl Probe {
    fn new() -> Arc<Self> {
        let p = Self::default();
        p.fail_after.store(u64::MAX, SeqCst);
        Arc::new(p)
    }
    fn stall(&self, yes: bool) {
        *self.stalled.lock().unwrap() = yes;
        self.resume.notify_all();
    }
    fn file(&self, segment: u64) -> Vec<u8> {
        self.files
            .lock()
            .unwrap()
            .get(&segment)
            .cloned()
            .unwrap_or_default()
    }
}

struct ProbeSink(Arc<Probe>, u64);

impl Sink for ProbeSink {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let mut stalled = self.0.stalled.lock().unwrap();
        while *stalled {
            stalled = self.0.resume.wait(stalled).unwrap();
        }
        drop(stalled);
        if self.0.written.fetch_add(buf.len() as u64, SeqCst) + buf.len() as u64
            > self.0.fail_after.load(SeqCst)
        {
            // A short write followed by the error, as a full disk would give.
            let half = buf.len() / 2;
            self.0
                .files
                .lock()
                .unwrap()
                .entry(self.1)
                .or_default()
                .extend_from_slice(&buf[..half]);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "no space left on device",
            ));
        }
        self.0.writes.fetch_add(1, SeqCst);
        self.0
            .files
            .lock()
            .unwrap()
            .entry(self.1)
            .or_default()
            .extend_from_slice(&buf);
        Ok(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        self.0.sink_syncs.fetch_add(1, SeqCst);
        Ok(())
    }
}

struct ProbeSegments(Arc<Probe>);

impl Segments for ProbeSegments {
    type Sink = ProbeSink;
    fn open(&mut self, segment: u64) -> io::Result<ProbeSink> {
        self.0.files.lock().unwrap().insert(segment, Vec::new());
        Ok(ProbeSink(self.0.clone(), segment))
    }
    fn sealed(&mut self, _segment: u64, _sink: ProbeSink) -> io::Result<()> {
        self.0.sealed.fetch_add(1, SeqCst);
        Ok(())
    }
    fn barrier(&mut self) -> io::Result<()> {
        self.0.barriers.fetch_add(1, SeqCst);
        Ok(())
    }
}

fn registry() -> (Channels, BTreeMap<String, u16>) {
    let mut c = Channels::new();
    let schema = c.schema("Blob", "jsonschema", b"{}").unwrap();
    let ids = TOPICS
        .iter()
        .map(|t| {
            (
                t.to_string(),
                c.channel(schema, t, "json", &BTreeMap::new()).unwrap(),
            )
        })
        .collect();
    (c, ids)
}

fn header(ids: &BTreeMap<String, u16>, s: &Sample) -> MessageHeader {
    MessageHeader {
        channel_id: ids[&s.topic],
        sequence: s.sequence,
        log_time: s.log_time,
        publish_time: s.publish_time,
    }
}

fn start(probe: &Arc<Probe>, opts: AppenderOptions) -> (Appender, BTreeMap<String, u16>) {
    let (channels, ids) = registry();
    (
        Appender::spawn(ProbeSegments(probe.clone()), channels, opts).unwrap(),
        ids,
    )
}

fn small_chunks() -> AppenderOptions {
    AppenderOptions::new().write_options(WriteOptions::new().chunk_size(2_000))
}

#[test]
fn nothing_blocks_and_nothing_is_lost_while_storage_stalls() {
    let probe = Probe::new();
    let (app, ids) = start(
        &probe,
        small_chunks()
            .max_jobs(50)
            .max_bytes(64 << 10)
            .max_job_bytes(20_000),
    );
    let input = samples(2_000, 41);
    probe.stall(true);

    let mut admitted = Vec::new();
    let mut full = 0;
    let started = std::time::Instant::now();
    for s in &input {
        match app.try_append(header(&ids, s), s.data.clone()) {
            Ok(_) => admitted.push(s.clone()),
            Err(r) => {
                // The rejected message comes back exactly as given.
                assert_eq!(r.input.data, s.data);
                assert_eq!(r.input.header, header(&ids, s));
                match r.reason {
                    RejectReason::Full => full += 1,
                    RejectReason::TooLarge => assert!(s.data.len() + 64 > 20_000),
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
    }
    // 2,000 offers against a stalled disk must take no time to speak of.
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "producers were held up: {:?}",
        started.elapsed()
    );
    assert!(
        full > 1_000,
        "the queue should have filled, got {full} rejections"
    );
    let status = app.status();
    assert_eq!(status.rejected_full, full);
    assert!(status.rejected_too_large > 0);
    assert_eq!(status.admitted_messages as usize, admitted.len());
    assert!(status.queue_high_jobs <= 50);
    assert!(status.queue_high_bytes <= 64 << 10);
    assert_eq!(status.readable_seq, 0);
    let stray = MessageHeader {
        channel_id: 9,
        ..Default::default()
    };
    assert_eq!(
        app.try_append(stray, vec![1]).unwrap_err().reason,
        RejectReason::UnknownChannel
    );

    // Finish is admitted even though the data queue is full, and a caller
    // that gives up waiting does not cancel it.
    app.request_finish(false);
    assert!(app.wait_finished(Some(Duration::from_millis(50))).is_none());
    assert_eq!(
        app.try_append(header(&ids, &input[0]), vec![])
            .unwrap_err()
            .reason,
        RejectReason::Closing
    );

    probe.stall(false);
    let report = app.finish(false).unwrap();
    assert_eq!(report.messages as usize, admitted.len());
    assert!(!report.synced);
    assert_eq!(reference_read(&probe.file(0)), admitted);
    assert_eq!(app.status().readable_seq, app.status().admitted_seq);
}

#[test]
fn ordinary_appending_and_rotation_never_sync() {
    let probe = Probe::new();
    let (app, ids) = start(&probe, small_chunks().segment_bytes(20_000));
    let input = samples(3_000, 42);
    for s in &input {
        let mut entry = (header(&ids, s), s.data.clone());
        loop {
            match app.try_append(entry.0, entry.1) {
                Ok(_) => break,
                Err(r) => {
                    assert_eq!(r.reason, RejectReason::Full);
                    entry = (r.input.header, r.input.data);
                    thread::yield_now();
                }
            }
        }
    }
    assert!(app.wait_readable(2_900, Duration::from_secs(20)));
    let status = app.status();
    assert!(
        status.rotations >= 5,
        "expected several rotations, got {}",
        status.rotations
    );
    assert_eq!(status.syncs, 0);
    assert_eq!(probe.sink_syncs.load(SeqCst), 0);
    assert_eq!(probe.barriers.load(SeqCst), 0);

    // Sealing without a barrier still syncs nothing.
    let report = app.finish(false).unwrap();
    assert_eq!(probe.sink_syncs.load(SeqCst), 0);
    assert_eq!(probe.barriers.load(SeqCst), 0);
    assert_eq!(app.status().syncs, 0);
    assert_eq!(
        report.last_segment,
        status.rotations.max(app.status().rotations)
    );
    assert_eq!(probe.sealed.load(SeqCst), report.last_segment + 1);

    // Every segment is a complete MCAP file, and together they hold the
    // input in order.
    let mut all = Vec::new();
    for segment in 0..=report.last_segment {
        let file = probe.file(segment);
        assert!(
            file.len() >= 20_000 || segment == report.last_segment,
            "segment {segment} rotated early"
        );
        let summary = mcap::Summary::read(&file).unwrap().unwrap();
        assert_eq!(summary.channels.len(), 3);
        all.extend(reference_read(&file));
    }
    assert_eq!(all, input);
}

#[test]
fn a_barrier_covers_the_last_segment_and_the_earlier_ones() {
    let probe = Probe::new();
    let (app, ids) = start(&probe, small_chunks().segment_bytes(30_000));
    // Hold storage still so that every request is in before the finish starts.
    probe.stall(true);
    for s in &samples(800, 43) {
        app.try_append(header(&ids, s), s.data.clone()).unwrap();
    }
    // One caller asks for a barrier without waiting; then several more ask
    // at once, with and without one. All of them get one result.
    assert!(!app.status().closing);
    app.request_finish(true);
    assert!(app.status().closing && !app.status().finished);
    let callers: Vec<_> = (0..6)
        .map(|i| {
            let app = app.clone();
            thread::spawn(move || app.finish(i % 2 == 0))
        })
        .collect();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(probe.sealed.load(SeqCst), 0);
    probe.stall(false);
    let results: Vec<_> = callers
        .into_iter()
        .map(|c| c.join().unwrap().unwrap())
        .collect();
    assert!(results.windows(2).all(|w| w[0] == w[1]));
    assert_eq!(results[0].messages, 800);
    assert!(results[0].synced && results[0].last_segment >= 1);
    // One sync of the last segment's sink, one barrier for the earlier
    // segments and the directory; rotation itself synced nothing.
    assert_eq!(probe.barriers.load(SeqCst), 1);
    assert_eq!(probe.sink_syncs.load(SeqCst), 1);
    assert_eq!(app.status().syncs, 2);
    assert_eq!(app.finish(true).unwrap(), results[0]);
    assert_eq!(probe.barriers.load(SeqCst), 1);
    let status = app.status();
    assert!(status.closing && status.finished && !status.failed);
}

#[test]
fn readable_trails_admitted_and_never_includes_a_partial_chunk() {
    let probe = Probe::new();
    let (app, ids) = start(&probe, small_chunks());
    let input = samples(500, 44);
    let mut seqs = Vec::new();
    for s in &input {
        seqs.push(app.try_append(header(&ids, s), s.data.clone()).unwrap().seq);
    }
    assert_eq!(seqs, (1..=500).collect::<Vec<u64>>());

    // Let the writer drain the queue, then give it time it must not use.
    while app.status().written_messages < 500 {
        thread::yield_now();
    }
    thread::sleep(Duration::from_millis(150));
    let status = app.status();
    let readable = status.readable_seq as usize;
    assert!(
        readable > 300 && readable < 500,
        "readable_seq = {readable}"
    );
    assert!(
        !app.wait_readable(500, Duration::from_millis(100)),
        "an idle writer flushed a partial chunk"
    );
    assert_eq!(app.status().readable_seq as usize, readable);
    assert_eq!(status.syncs, 0);

    // A reader sees exactly the readable prefix, through the live index,
    // and the file holds nothing beyond it.
    let live = app.live();
    let file = probe.file(0);
    assert_eq!(live.readable_len, file.len() as u64);
    assert_eq!(live.segment, 0);
    let mut r =
        IndexedReader::with_summary(MemSource(&file), live.summary.clone(), ReadOptions::new());
    let mut got = Vec::new();
    r.messages(&Query::new().order(Order::File))
        .unwrap()
        .for_each(|m| {
            got.push(sample_of(&m));
            Ok(())
        })
        .unwrap();
    assert_eq!(got, input[..readable]);

    // The newest readable rows, newest first, as a log browser would ask.
    let mut newest = Vec::new();
    let mut page = r
        .messages(&Query::new().order(Order::ReverseLogTime))
        .unwrap();
    while newest.len() < 30 {
        newest.push(page.next().unwrap().unwrap().log_time);
    }
    let mut want: Vec<u64> = input[..readable].iter().map(|s| s.log_time).collect();
    want.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(newest, want[..30]);

    app.finish(false).unwrap();
    assert_eq!(app.status().readable_seq, 500);
    assert_eq!(reference_read(&probe.file(0)), input);
}

#[test]
fn a_unit_is_admitted_whole_and_stored_whole() {
    let probe = Probe::new();
    let mut channels = Channels::new();
    let events = channels
        .channel(0, "/events", "json", &BTreeMap::new())
        .unwrap();
    let cursor = channels
        .channel(0, "/cursor", "json", &BTreeMap::new())
        .unwrap();
    let opts = small_chunks().max_job_bytes(8_000);
    let app: Appender<Arc<[u8]>> =
        Appender::spawn(ProbeSegments(probe.clone()), channels, opts).unwrap();

    let body: Arc<[u8]> = vec![9u8; 150].into();
    let mut time = 0u64;
    let mut unit_of = BTreeMap::new();
    for unit in 1..=300u32 {
        let mut entries = Vec::new();
        for _ in 0..(unit % 9) {
            time += 1;
            unit_of.insert(time, unit);
            // The payload is shared, not copied, into the queue.
            entries.push(Entry {
                header: MessageHeader {
                    channel_id: events,
                    sequence: unit,
                    log_time: time,
                    publish_time: 0,
                },
                data: body.clone(),
            });
        }
        time += 1;
        unit_of.insert(time, unit);
        // A unit made only of its cursor is fine too.
        entries.push(Entry {
            header: MessageHeader {
                channel_id: cursor,
                sequence: unit,
                log_time: time,
                publish_time: 0,
            },
            data: unit.to_le_bytes().to_vec().into(),
        });
        let mut pending = entries;
        loop {
            match app.try_append_unit(pending) {
                Ok(_) => break,
                Err(r) => {
                    assert_eq!(r.reason, RejectReason::Full);
                    pending = r.input;
                    thread::yield_now();
                }
            }
        }
    }
    let huge = vec![Entry {
        header: MessageHeader {
            channel_id: events,
            ..Default::default()
        },
        data: vec![0u8; 9_000].into(),
    }];
    let rejected = app.try_append_unit(huge).unwrap_err();
    assert_eq!(
        (rejected.reason, rejected.input.len()),
        (RejectReason::TooLarge, 1)
    );
    let mixed = vec![
        Entry {
            header: MessageHeader {
                channel_id: events,
                ..Default::default()
            },
            data: body.clone(),
        },
        Entry {
            header: MessageHeader {
                channel_id: 7,
                ..Default::default()
            },
            data: body.clone(),
        },
    ];
    assert_eq!(
        app.try_append_unit(mixed).unwrap_err().reason,
        RejectReason::UnknownChannel
    );
    app.finish(false).unwrap();

    let file = probe.file(0);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    assert!(summary.chunk_indexes.len() > 30);
    let mut home = BTreeMap::new();
    for (i, ci) in summary.chunk_indexes.iter().enumerate() {
        for t in ci.message_start_time..=ci.message_end_time {
            if let Some(prev) = home.insert(unit_of[&t], i) {
                assert_eq!(prev, i, "unit {} is split across chunks", unit_of[&t]);
            }
        }
    }
    assert_eq!(home.len(), 300);

    // The last cursor is one reverse read away.
    let mut r = IndexedReader::new(MemSource(&file)).unwrap();
    let mut q = r
        .messages(
            &Query::new()
                .topics(["/cursor"])
                .order(Order::ReverseLogTime),
        )
        .unwrap();
    assert_eq!(q.next().unwrap().unwrap().data, 300u32.to_le_bytes());
}

#[test]
fn a_storage_failure_stops_the_writer_and_is_reported_to_everyone() {
    let probe = Probe::new();
    let (app, ids) = start(&probe, small_chunks());
    probe.fail_after.store(30_000, SeqCst);
    let input = samples(3_000, 45);
    let mut failed_at = None;
    for (i, s) in input.iter().enumerate() {
        match app.try_append(header(&ids, s), s.data.clone()) {
            Ok(_) => {}
            Err(r) if r.reason == RejectReason::Full => thread::sleep(Duration::from_millis(1)),
            Err(r) => {
                assert_eq!(r.reason, RejectReason::Failed);
                failed_at = Some(i);
                break;
            }
        }
    }
    assert!(
        failed_at.is_some(),
        "appends kept being admitted after the disk filled"
    );
    let errors: Vec<_> = (0..3).map(|_| app.finish(true).unwrap_err()).collect();
    assert!(
        errors[0].to_string().contains("no space left"),
        "{}",
        errors[0]
    );
    assert!(errors.windows(2).all(|w| w[0] == w[1]));
    assert!(!app.wait_readable(u64::MAX, Duration::from_millis(10)));
    assert_eq!(probe.sink_syncs.load(SeqCst), 0);
    assert!(app.status().failed && app.status().finished);

    // The chunk that failed is not readable, and everything that was
    // declared readable can be recovered from the torn file.
    let status = app.status();
    let file = probe.file(0);
    let rec = safe_mcap::recover(MemSource(&file)).unwrap();
    assert!(!rec.is_sealed());
    assert!(
        rec.torn_bytes() > 0,
        "the short write should have left a torn tail"
    );
    let recovered = rec.summary().statistics.as_ref().unwrap().message_count;
    // Every chunk declared readable is in the recovered file, unchanged.
    // Recovery may find one more: a chunk whose own bytes all landed before
    // the failure, though the write that carried it did not complete.
    let (live, found) = (
        app.live().summary.chunk_indexes,
        &rec.summary().chunk_indexes,
    );
    assert!(
        found.len() >= live.len() && found.len() <= live.len() + 1,
        "live {} recovered {}",
        live.len(),
        found.len()
    );
    assert_eq!(live[..], found[..live.len()]);
    assert!(
        status.readable_seq <= recovered,
        "claimed {} readable, file holds {recovered}",
        status.readable_seq
    );
    assert!(status.readable_seq > 0);
}

#[test]
fn dropping_every_handle_seals_the_file() {
    let probe = Probe::new();
    let (app, ids) = start(&probe, small_chunks());
    let input = samples(100, 46);
    for s in &input {
        app.try_append(header(&ids, s), s.data.clone()).unwrap();
    }
    let clone = app.clone();
    drop(app);
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        probe.sealed.load(SeqCst),
        0,
        "one dropped handle must not finish the file"
    );
    drop(clone);
    for _ in 0..2_000 {
        if probe.sealed.load(SeqCst) == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(probe.sealed.load(SeqCst), 1);
    assert_eq!(probe.sink_syncs.load(SeqCst), 0);
    assert_eq!(reference_read(&probe.file(0)), input);
}

#[test]
fn many_producers_share_one_appender() {
    let probe = Probe::new();
    let (app, ids) = start(
        &probe,
        AppenderOptions::new().write_options(WriteOptions::new().chunk_size(16_000)),
    );
    let channel = ids["/imu"];
    let producers: Vec<_> = (0..8u32)
        .map(|p| {
            let app = app.clone();
            thread::spawn(move || {
                let mut sent = 0u32;
                while sent < 2_000 {
                    let h = MessageHeader {
                        channel_id: channel,
                        sequence: sent,
                        log_time: u64::from(p),
                        publish_time: 0,
                    };
                    if app.try_append(h, p.to_le_bytes().to_vec()).is_ok() {
                        sent += 1;
                    } else {
                        thread::yield_now();
                    }
                }
            })
        })
        .collect();
    producers.into_iter().for_each(|p| p.join().unwrap());
    assert_eq!(app.finish(false).unwrap().messages, 16_000);

    // Each producer's messages are all there and in the order it sent them.
    let mut next = [0u32; 8];
    for m in reference_read(&probe.file(0)) {
        let p = m.log_time as usize;
        assert_eq!(m.sequence, next[p]);
        next[p] += 1;
    }
    assert_eq!(next, [2_000; 8]);
}

#[test]
fn directory_segments_survive_a_restart() {
    let dir = TempDir::new("segments");
    let (channels, ids) = registry();
    let opts = || small_chunks().segment_bytes(25_000);
    let input = samples(1_500, 47);

    let app: Appender =
        Appender::spawn(DirSegments::new(&dir.0, "log"), channels.clone(), opts()).unwrap();
    for s in &input[..900] {
        while app.try_append(header(&ids, s), s.data.clone()).is_err() {
            thread::yield_now();
        }
    }
    let first = app.finish(true).unwrap();
    assert!(first.synced && first.last_segment >= 2);
    assert_eq!(app.status().syncs, 2);

    // Pretend the next run crashed: tear the tail off its only segment.
    let next = first.last_segment + 1;
    let app: Appender = Appender::spawn(
        DirSegments::new(&dir.0, "log"),
        channels.clone(),
        opts().first_segment(next).segment_bytes(u64::MAX),
    )
    .unwrap();
    for s in &input[900..1_200] {
        app.try_append(header(&ids, s), s.data.clone()).unwrap();
    }
    app.finish(false).unwrap();
    let torn_path = DirSegments::path_in(&dir.0, "log", next);
    let whole = std::fs::read(&torn_path).unwrap();
    let chunks = Summary::read(&mut MemSource(&whole), true)
        .unwrap()
        .unwrap()
        .chunk_indexes;
    let cut = chunks[chunks.len() - 1].chunk_start_offset + 40;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&torn_path)
        .unwrap()
        .set_len(cut)
        .unwrap();

    // On the next start: seal what survived, then carry on in a new segment.
    let repair = safe_mcap::recover::repair_file(&torn_path).unwrap();
    assert!(!repair.was_sealed);
    assert_eq!(repair.torn_bytes, 40);
    let survived = 900 + repair.messages as usize;
    assert!(survived < 1_200 && survived > 1_100);
    let app: Appender = Appender::spawn(
        DirSegments::new(&dir.0, "log"),
        channels,
        opts().first_segment(next + 1),
    )
    .unwrap();
    for s in &input[survived..] {
        while app.try_append(header(&ids, s), s.data.clone()).is_err() {
            thread::yield_now();
        }
    }
    let last = app.finish(true).unwrap();

    let mut all = Vec::new();
    for segment in 0..=last.last_segment {
        let path = DirSegments::path_in(&dir.0, "log", segment);
        let mut r = IndexedReader::open(&path).unwrap();
        r.messages(&Query::new().order(Order::File))
            .unwrap()
            .for_each(|m| {
                all.push(sample_of(&m));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            reference_read(&std::fs::read(&path).unwrap()).len() as u64,
            r.summary().statistics.as_ref().unwrap().message_count
        );
    }
    assert_eq!(all, input);
}

#[test]
fn messages_of_one_size_still_rotate_on_chunk_boundaries() {
    // Uniform messages never fill a chunk exactly; each chunk is closed to
    // make room for the next message. Rotation has to notice that boundary.
    let probe = Probe::new();
    let opts = AppenderOptions::new().segment_bytes(5_000).write_options(
        WriteOptions::new()
            .chunk_size(1_000)
            .compression(safe_mcap::Compression::None),
    );
    let (app, ids) = start(&probe, opts);
    let channel = ids["/imu"];
    for i in 0..600u32 {
        let h = MessageHeader {
            channel_id: channel,
            sequence: i,
            log_time: u64::from(i),
            publish_time: 0,
        };
        while app.try_append(h, vec![i as u8; 69]).is_err() {
            thread::yield_now();
        }
    }
    let report = app.finish(false).unwrap();
    assert!(report.last_segment >= 8, "{report:?}");
    assert_eq!(app.status().rotations, report.last_segment);

    let mut next = 0u32;
    for segment in 0..=report.last_segment {
        let file = probe.file(segment);
        let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
        let data_end = summary.chunk_indexes.last().map_or(0, |c| {
            c.chunk_start_offset + c.chunk_length + c.message_index_length
        });
        // At most one chunk past the limit, and no chunk cut short to rotate.
        assert!(
            data_end < 5_000 + 1_300,
            "segment {segment} holds {data_end} bytes of data"
        );
        if segment < report.last_segment {
            assert!(
                data_end >= 5_000,
                "segment {segment} rotated early at {data_end}"
            );
            assert!(
                summary
                    .chunk_indexes
                    .iter()
                    .all(|c| c.uncompressed_size > 900),
                "segment {segment} has a short chunk"
            );
        }
        for m in reference_read(&file) {
            assert_eq!(m.sequence, next);
            next += 1;
        }
    }
    assert_eq!(next, 600);
}

#[test]
fn one_live_snapshot_opens_every_segment_the_right_way() {
    let dir = TempDir::new("live");
    let (channels, ids) = registry();
    let opts = small_chunks().segment_bytes(20_000);
    let app: Appender = Appender::spawn(DirSegments::new(&dir.0, "log"), channels, opts).unwrap();
    let input = samples(1_200, 48);
    let mut last = 0;
    for s in &input {
        loop {
            match app.try_append(header(&ids, s), s.data.clone()) {
                Ok(a) => break last = a.seq,
                Err(_) => thread::yield_now(),
            }
        }
    }
    while app.status().written_messages < 1_200 {
        thread::yield_now();
    }
    let live = app.live();
    assert!(live.segment >= 2);
    let readable = app.status().readable_seq as usize;
    assert!(
        readable < last as usize,
        "the open chunk should still be in memory"
    );

    // Sealed segments through their own summaries, the live one through
    // the snapshot, and nothing from a segment the snapshot does not know.
    let mut got = Vec::new();
    for segment in 0..=live.segment + 1 {
        let path = DirSegments::path_in(&dir.0, "log", segment);
        let Ok(file) = std::fs::File::open(&path) else {
            assert_eq!(segment, live.segment + 1);
            continue;
        };
        match live.open(segment, file, ReadOptions::new()).unwrap() {
            Some(mut reader) => reader
                .messages(&Query::new().order(Order::File))
                .unwrap()
                .for_each(|m| {
                    got.push(sample_of(&m));
                    Ok(())
                })
                .unwrap(),
            None => assert!(segment > live.segment),
        }
    }
    assert_eq!(got, input[..readable]);

    // The file being written has no summary, which is why it needs the snapshot.
    let active = DirSegments::path_in(&dir.0, "log", live.segment);
    assert!(IndexedReader::open(&active).is_err());
    app.finish(false).unwrap();
    assert!(IndexedReader::open(&active).is_ok());
}
