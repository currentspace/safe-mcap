//! A compact pass over every pure-Rust code path, sized to run under Miri:
//!
//! ```text
//! cargo +nightly miri test --lib --test miri
//! ```
//!
//! This crate has no `unsafe` of its own, so what Miri checks here is the
//! `unsafe` inside the dependencies these paths reach (the standard library
//! and the Zstandard decoder's ring buffer) and, for the appender, data
//! races and deadlocks between its threads. Nothing here touches a file or
//! the reference `mcap` crate, neither of which Miri can execute.
//!
//! The same tests run natively under plain `cargo test`.

mod common;

use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use common::*;
use safe_mcap::{
    Appender, Attachment, IndexedReader, LinearReader, McapError, MessageHeader, Metadata, Order,
    Query, ReadOptions, Record, Summary, WriteOptions, Writer,
    appender::{AppenderOptions, Channels, Entry, RejectReason, Segments},
    crc32::crc32,
    io::{MemSource, Sink, StreamSource},
    recover,
};

/// Like `samples`, with payloads short enough for an interpreter.
fn small(count: usize, seed: u64) -> Vec<Sample> {
    let mut out = samples(count, seed);
    for s in &mut out {
        s.data.truncate(180);
    }
    out
}

fn linear(file: &[u8], block: usize) -> Vec<Sample> {
    let opts = ReadOptions::new()
        .block_size(block)
        .read_ahead(3)
        .data_crc(true);
    let mut r = LinearReader::with_options(StreamSource::new(file), opts);
    let mut out = Vec::new();
    while let Some(m) = r.next_message().unwrap() {
        out.push(sample_of(&m));
    }
    out
}

fn indexed(file: &[u8], summary: Option<Summary>, q: &Query) -> Vec<Sample> {
    let mut r = match summary {
        Some(s) => IndexedReader::with_summary(MemSource(file), s, ReadOptions::new()),
        None => IndexedReader::new(MemSource(file)).unwrap(),
    };
    let mut out = Vec::new();
    let mut m = r.messages(q).unwrap();
    while let Some(msg) = m.next().unwrap() {
        out.push(sample_of(&msg));
    }
    out
}

#[test]
fn write_then_read_every_way() {
    let input = small(70, 61);
    let sorted = by_log_time(&input);
    for compression in compressions() {
        let opts = WriteOptions::new()
            .compression(compression)
            .chunk_size(900)
            .chunk_messages(40);
        let file = write(opts, &input);
        assert_eq!(linear(&file, 4096), input, "{compression:?}");
        assert_eq!(
            indexed(&file, None, &Query::new().order(Order::File)),
            input,
            "{compression:?}"
        );
        assert_eq!(
            indexed(&file, None, &Query::new()),
            sorted,
            "{compression:?}"
        );
        let mut reversed = sorted.clone();
        reversed.reverse();
        assert_eq!(
            indexed(&file, None, &Query::new().order(Order::ReverseLogTime)),
            reversed,
            "{compression:?}"
        );

        let (lo, hi) = (sorted[20].log_time, sorted[50].log_time);
        let want: Vec<_> = sorted
            .iter()
            .filter(|s| s.log_time >= lo && s.log_time < hi && s.topic == "/imu")
            .cloned()
            .collect();
        assert_eq!(
            indexed(
                &file,
                None,
                &Query::new().topics(["/imu"]).time_range(lo..hi)
            ),
            want,
            "{compression:?}"
        );
    }
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
}

#[test]
fn every_record_kind_round_trips() {
    let mut w = Writer::new(Vec::new(), WriteOptions::new().chunk_size(300)).unwrap();
    let ids = channels(&mut w);
    let header = MessageHeader {
        channel_id: ids["/imu"],
        sequence: 1,
        log_time: 2,
        publish_time: 3,
    };
    w.write_message(&header, b"one").unwrap();
    let attachment = Attachment {
        log_time: 4,
        create_time: 5,
        name: "a.bin".into(),
        media_type: "application/octet-stream".into(),
        data: vec![1, 2, 3, 4, 5].into(),
    };
    w.attach(&attachment).unwrap();
    let metadata = Metadata {
        name: "run".into(),
        metadata: [("k".to_owned(), "v".to_owned())].into(),
    };
    w.write_metadata(&metadata).unwrap();
    let cursor = MessageHeader {
        channel_id: ids["/log"],
        sequence: 2,
        log_time: 6,
        publish_time: 6,
    };
    w.write_unit(&[(header, b"two"), (cursor, b"cursor")])
        .unwrap();
    w.flush().unwrap();
    w.sync().unwrap();
    let file = w.into_inner().unwrap();

    let mut kinds = BTreeMap::new();
    let mut r = LinearReader::new(MemSource(&file));
    while let Some(record) = r.next_record().unwrap() {
        let name = match record {
            Record::Header(_) => "header",
            Record::Footer(_) => "footer",
            Record::Schema(_) => "schema",
            Record::Channel(_) => "channel",
            Record::Message(_) => "message",
            Record::MessageIndex(_) => "message index",
            Record::ChunkIndex(_) => "chunk index",
            Record::Attachment(a) => {
                assert_eq!(a, attachment);
                "attachment"
            }
            Record::AttachmentIndex(_) => "attachment index",
            Record::Statistics(_) => "statistics",
            Record::Metadata(_) => "metadata",
            Record::MetadataIndex(_) => "metadata index",
            Record::SummaryOffset(_) => "summary offset",
            Record::DataEnd(_) => "data end",
            Record::Chunk(_) | Record::Unknown { .. } => panic!("unexpected {record:?}"),
        };
        *kinds.entry(name).or_insert(0) += 1;
    }
    assert_eq!(kinds["message"], 3);
    assert_eq!(kinds.len(), 14);

    let mut r = IndexedReader::new(MemSource(&file)).unwrap();
    let summary = r.summary().clone();
    assert_eq!(
        r.attachment(&summary.attachment_indexes[0]).unwrap(),
        attachment
    );
    assert_eq!(r.metadata(&summary.metadata_indexes[0]).unwrap(), metadata);
}

#[test]
fn torn_and_damaged_files_recover() {
    let input = small(60, 62);
    for compression in compressions() {
        let opts = WriteOptions::new().compression(compression).chunk_size(700);
        let file = write(opts.clone(), &input);
        let chunks = Summary::read(&mut MemSource(&file), true)
            .unwrap()
            .unwrap()
            .chunk_indexes;
        assert!(chunks.len() >= 4);
        let last = &chunks[chunks.len() - 1];
        let after_chunk = (last.chunk_start_offset + last.chunk_length) as usize;

        // Mid-chunk, mid-message-index, mid-summary, and one byte short.
        for cut in [
            after_chunk - 5,
            after_chunk + 12,
            file.len() - 60,
            file.len() - 1,
        ] {
            let torn = &file[..cut];
            let rec = recover(MemSource(torn)).unwrap();
            assert!(!rec.is_sealed());
            let kept = rec.summary().statistics.as_ref().unwrap().message_count as usize;
            assert_eq!(
                indexed(
                    torn,
                    Some(rec.summary().clone()),
                    &Query::new().order(Order::File)
                ),
                input[..kept]
            );

            let valid = rec.valid_len() as usize;
            let mut w = Writer::resume(torn[..valid].to_vec(), rec, opts.clone()).unwrap();
            let channel = w.channels()[0].id;
            w.write_message(
                &MessageHeader {
                    channel_id: channel,
                    sequence: 999,
                    log_time: 1,
                    publish_time: 1,
                },
                b"new",
            )
            .unwrap();
            let fixed = w.into_inner().unwrap();
            let all = linear(&fixed, 4096);
            assert_eq!(all[..kept], input[..kept]);
            assert_eq!(all.len(), kept + 1);
            assert!(recover(MemSource(&fixed)).unwrap().is_sealed());
            assert_eq!(indexed(&fixed, None, &Query::new().order(Order::File)), all);
        }

        // A flipped byte inside a chunk is a gap, not a failure.
        let mut bad = file.clone();
        bad[(chunks[1].chunk_start_offset + chunks[1].chunk_length - 3) as usize] ^= 0x40;
        let rec = recover(MemSource(&bad)).unwrap();
        assert_eq!(rec.gaps().len(), 1, "{compression:?}");
        assert_eq!(rec.summary().chunk_indexes.len(), chunks.len() - 1);
        let mut r = LinearReader::new(MemSource(&bad));
        let outcome = loop {
            match r.next_message() {
                Ok(Some(_)) => {}
                Ok(None) => break Ok(()),
                Err(e) => break Err(e),
            }
        };
        assert!(matches!(
            outcome,
            Err(McapError::CrcMismatch { .. } | McapError::Decompression(_))
        ));
    }
}

#[test]
fn garbage_is_rejected_without_panicking() {
    let input = small(25, 63);
    let mut rng = Rng(64);
    for compression in compressions() {
        let file = write(
            WriteOptions::new().compression(compression).chunk_size(500),
            &input,
        );
        for _ in 0..12 {
            let mut bad = file.clone();
            let at = rng.below(bad.len() as u64 - 8) as usize;
            bad[at..at + 8].copy_from_slice(&rng.next().to_le_bytes());
            let mut r = LinearReader::new(MemSource(&bad));
            while let Ok(Some(_)) = r.next_record() {}
            if let Ok(mut r) = IndexedReader::new(MemSource(&bad)) {
                if let Ok(mut m) = r.messages(&Query::new().order(Order::ReverseLogTime)) {
                    while let Ok(Some(_)) = m.next() {}
                }
            }
            let _ = recover(MemSource(&bad));
        }
    }
}

/// Segments kept in memory, shared with the test.
#[derive(Clone, Default)]
struct Store(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    files: BTreeMap<u64, Vec<u8>>,
    syncs: u32,
    barriers: u32,
}

struct StoreSink(Store, u64);

impl Sink for StoreSink {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.0
            .0
            .lock()
            .unwrap()
            .files
            .entry(self.1)
            .or_default()
            .extend_from_slice(&buf);
        Ok(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        self.0.0.lock().unwrap().syncs += 1;
        Ok(())
    }
}

impl Segments for Store {
    type Sink = StoreSink;
    fn open(&mut self, segment: u64) -> io::Result<StoreSink> {
        self.0.lock().unwrap().files.insert(segment, Vec::new());
        Ok(StoreSink(self.clone(), segment))
    }
    fn barrier(&mut self) -> io::Result<()> {
        self.0.lock().unwrap().barriers += 1;
        Ok(())
    }
}

#[test]
fn appender_threads_are_race_free() {
    let store = Store::default();
    let mut channels = Channels::new();
    let schema = channels.schema("Blob", "jsonschema", b"{}").unwrap();
    let events = channels
        .channel(schema, "/events", "json", &BTreeMap::new())
        .unwrap();
    let cursor = channels
        .channel(0, "/cursor", "json", &BTreeMap::new())
        .unwrap();
    let opts = AppenderOptions::new()
        .max_jobs(16)
        .max_bytes(8_000)
        .segment_bytes(1_500)
        // Stored uncompressed, so the repetitive payload still fills segments.
        .write_options(
            WriteOptions::new()
                .chunk_size(400)
                .compression(safe_mcap::Compression::None),
        );
    let app: Appender<Arc<[u8]>> = Appender::spawn(store.clone(), channels, opts).unwrap();

    const PRODUCERS: u32 = 3;
    const EACH: u32 = 30;
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|p| {
            let app = app.clone();
            thread::spawn(move || {
                let body: Arc<[u8]> = vec![p as u8; 40].into();
                let mut rejected = 0u32;
                for i in 0..EACH {
                    let header = MessageHeader {
                        channel_id: events,
                        sequence: i,
                        log_time: u64::from(p),
                        publish_time: 0,
                    };
                    // Alternate single messages with units that carry a cursor.
                    if i % 2 == 0 {
                        let mut entry = (header, body.clone());
                        while let Err(r) = app.try_append(entry.0, entry.1) {
                            assert_eq!(r.reason, RejectReason::Full);
                            rejected += 1;
                            entry = (r.input.header, r.input.data);
                            thread::yield_now();
                        }
                    } else {
                        let mark = MessageHeader {
                            channel_id: cursor,
                            sequence: i,
                            log_time: u64::from(p),
                            publish_time: 0,
                        };
                        let mut unit = vec![
                            Entry {
                                header,
                                data: body.clone(),
                            },
                            Entry {
                                header: mark,
                                data: body.clone(),
                            },
                        ];
                        while let Err(r) = app.try_append_unit(unit) {
                            assert_eq!(r.reason, RejectReason::Full);
                            rejected += 1;
                            unit = r.input;
                            thread::yield_now();
                        }
                    }
                }
                rejected
            })
        })
        .collect();

    // A reader follows the live index while the producers run.
    let watcher = {
        let (app, store) = (app.clone(), store.clone());
        thread::spawn(move || {
            let mut most = 0;
            for _ in 0..20 {
                let live = app.live();
                let file = store
                    .0
                    .lock()
                    .unwrap()
                    .files
                    .get(&live.segment)
                    .cloned()
                    .unwrap_or_default();
                if file.len() as u64 >= live.readable_len && !live.summary.chunk_indexes.is_empty()
                {
                    let mut r = live
                        .open(live.segment, MemSource(&file), ReadOptions::new())
                        .unwrap()
                        .unwrap();
                    assert!(
                        live.open(live.segment + 1, MemSource(&file), ReadOptions::new())
                            .unwrap()
                            .is_none()
                    );
                    let mut n = 0;
                    let mut m = r
                        .messages(&Query::new().order(Order::ReverseLogTime))
                        .unwrap();
                    while m.next().unwrap().is_some() {
                        n += 1;
                    }
                    most = most.max(n);
                }
                let _ = app.status();
                thread::yield_now();
            }
            most
        })
    };

    let rejected: u32 = producers.into_iter().map(|p| p.join().unwrap()).sum();
    watcher.join().unwrap();
    let total = u64::from(PRODUCERS * (EACH + EACH / 2));
    assert_eq!(app.status().admitted_messages, total);
    assert_eq!(app.status().rejected_full, u64::from(rejected));
    assert_eq!(app.status().syncs, 0);
    assert_eq!(store.0.lock().unwrap().syncs, 0);

    // Two callers finish together; one of them asks for the barrier.
    let other = {
        let app = app.clone();
        thread::spawn(move || app.finish(false))
    };
    let report = app.finish(true).unwrap();
    assert_eq!(other.join().unwrap().unwrap(), report);
    assert_eq!(report.messages, total);
    assert!(
        report.last_segment >= 2,
        "expected rotation, got {report:?}"
    );
    assert!(app.wait_readable(app.status().admitted_seq, Duration::from_secs(1)));
    assert_eq!(
        app.try_append(MessageHeader::default(), Vec::new().into())
            .unwrap_err()
            .reason,
        RejectReason::Closing
    );

    let inner = store.0.lock().unwrap();
    if report.synced {
        assert_eq!((inner.syncs, inner.barriers), (1, 1));
    }
    let mut next = [0u32; PRODUCERS as usize];
    let mut cursors = 0;
    for file in inner.files.values() {
        let mut r = IndexedReader::new(MemSource(file)).unwrap();
        let mut m = r.messages(&Query::new().order(Order::File)).unwrap();
        while let Some(msg) = m.next().unwrap() {
            let p = msg.log_time as usize;
            if msg.channel.topic == "/cursor" {
                // A cursor always directly follows the event it belongs to.
                assert_eq!(msg.sequence + 1, next[p]);
                cursors += 1;
            } else {
                assert_eq!(msg.sequence, next[p], "producer {p} out of order");
                next[p] += 1;
            }
        }
    }
    assert_eq!(next, [EACH; PRODUCERS as usize]);
    assert_eq!(cursors, PRODUCERS * EACH / 2);
}
