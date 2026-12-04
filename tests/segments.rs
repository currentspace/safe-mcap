//! Segments in a directory across restarts: nothing that exists is ever
//! overwritten, an interrupted run does not stop the next one, and an index
//! of the caller's own can ride inside each sealed segment.

mod common;

use std::{collections::BTreeMap, fs, io, path::Path, thread};

use common::*;
use safe_mcap::{
    Appender, Attachment, IndexedReader, McapError, MessageHeader, Order, Query, Summary,
    WriteOptions,
    appender::{AppenderOptions, Channels, DirSegments, Entry, Segments},
    io::{FileSink, MemSource},
    recover::repair_file,
};

const PREFIX: &str = "log";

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

fn opts() -> AppenderOptions {
    AppenderOptions::new()
        .segment_bytes(25_000)
        .write_options(WriteOptions::new().chunk_size(2_000))
}

/// Appends `input` through `segments`, starting at segment `first`, and
/// finishes. Returns the last segment written.
fn append(segments: impl Segments, first: u64, input: &[Sample]) -> u64 {
    let (channels, ids) = registry();
    let app: Appender = Appender::spawn(segments, channels, opts().first_segment(first)).unwrap();
    for s in input {
        while app.try_append(header(&ids, s), s.data.clone()).is_err() {
            thread::yield_now();
        }
    }
    app.finish(true).unwrap().last_segment
}

/// Every message in every segment of `dir`, in segment and file order.
fn read_all(dir: &Path) -> Vec<Sample> {
    let mut all = Vec::new();
    for segment in DirSegments::list(dir, PREFIX).unwrap() {
        let mut r = IndexedReader::open(DirSegments::path_in(dir, PREFIX, segment)).unwrap();
        r.messages(&Query::new().order(Order::File))
            .unwrap()
            .for_each(|m| {
                all.push(sample_of(&m));
                Ok(())
            })
            .unwrap();
    }
    all
}

/// The bytes of every segment in `dir`, by number.
fn snapshot(dir: &Path) -> BTreeMap<u64, Vec<u8>> {
    DirSegments::list(dir, PREFIX)
        .unwrap()
        .into_iter()
        .map(|n| (n, fs::read(DirSegments::path_in(dir, PREFIX, n)).unwrap()))
        .collect()
}

fn is_already_exists(e: &McapError) -> bool {
    matches!(e, McapError::Io(e) if e.kind() == io::ErrorKind::AlreadyExists)
}

#[test]
fn an_existing_segment_is_never_overwritten() {
    let dir = TempDir::new("exclusive");
    let (channels, ids) = registry();

    // Starting on a number that is taken fails and leaves the file alone.
    let taken = DirSegments::path_in(&dir.0, PREFIX, 0);
    fs::write(&taken, b"test-seg").unwrap();
    let refused =
        Appender::<Vec<u8>>::spawn(DirSegments::new(&dir.0, PREFIX), channels.clone(), opts());
    let Err(error) = refused else {
        panic!("must not start on a segment that exists");
    };
    assert!(is_already_exists(&error));
    assert_eq!(fs::read(&taken).unwrap(), b"test-seg");

    // So does rotating onto one: the appender fails, the file survives, and
    // what was written before the rotation is all still there.
    let in_the_way = DirSegments::path_in(&dir.0, PREFIX, 2);
    fs::write(&in_the_way, b"test-seg").unwrap();
    let app: Appender = Appender::spawn(
        DirSegments::new(&dir.0, PREFIX),
        channels,
        opts().first_segment(1),
    )
    .unwrap();
    let input = samples(2_000, 53);
    let mut admitted = 0;
    for s in &input {
        if app.status().failed {
            break;
        }
        if app.try_append(header(&ids, s), s.data.clone()).is_ok() {
            admitted += 1;
        } else {
            thread::yield_now();
        }
    }
    assert!(app.finish(true).is_err(), "the rotation must have failed");
    assert!(admitted < input.len());
    assert_eq!(fs::read(&in_the_way).unwrap(), b"test-seg");
    assert_eq!(fs::read(&taken).unwrap(), b"test-seg");

    let first = DirSegments::path_in(&dir.0, PREFIX, 1);
    let mut kept = Vec::new();
    IndexedReader::open(&first)
        .unwrap()
        .messages(&Query::new().order(Order::File))
        .unwrap()
        .for_each(|m| {
            kept.push(sample_of(&m));
            Ok(())
        })
        .unwrap();
    assert!(!kept.is_empty());
    assert_eq!(kept, input[..kept.len()]);
}

#[test]
fn listing_reports_exactly_the_segments_and_fails_loudly() {
    let dir = TempDir::new("listing");
    for name in [
        "log-00000003.mcap",
        "log-00000002.mcap",
        "log-123456789.mcap",
        "log-3.mcap",
        "log-+0000004.mcap",
        "log-00000005.mcap.tmp",
        "other-00000001.mcap",
        "log2-00000007.mcap",
    ] {
        fs::write(dir.path(name), b"").unwrap();
    }
    assert_eq!(
        DirSegments::list(&dir.0, PREFIX).unwrap(),
        [2, 3, 123_456_789]
    );

    // A directory that cannot be read is an error, not an empty archive.
    let missing = dir.path("not-there");
    assert!(DirSegments::list(&missing, PREFIX).is_err());
    assert!(DirSegments::attach(&missing, PREFIX).is_err());
}

#[test]
fn an_interrupted_creation_does_not_stop_the_next_start() {
    let dir = TempDir::new("interrupted");
    let input = samples(1_200, 59);
    let last = append(DirSegments::new(&dir.0, PREFIX), 0, &input[..800]);
    assert!(last >= 2);
    let before = snapshot(&dir.0);

    // What a file looks like when the run died while creating it: every
    // length from nothing up to one byte short of a whole header.
    let whole = &before[&0];
    let header_end = 8 + 9 + u64::from_le_bytes(whole[9..17].try_into().unwrap()) as usize;
    let mut next = last + 1;
    for cut in [0, 3, 8, 12, 17, header_end - 1] {
        let path = DirSegments::path_in(&dir.0, PREFIX, next);
        fs::write(&path, &whole[..cut]).unwrap();

        let (_, found) = DirSegments::attach(&dir.0, PREFIX).unwrap();
        assert_eq!(found.next_segment, next + 1, "cut {cut}");
        assert!(found.unreadable.is_empty(), "cut {cut}");
        assert_eq!(found.repaired.len(), 1, "cut {cut}");
        let (segment, repair) = &found.repaired[0];
        assert_eq!(*segment, next);
        assert!(!repair.was_sealed);
        assert_eq!((repair.torn_bytes, repair.messages), (cut as u64, 0));

        // It is now a valid file with nothing in it.
        let mut r = IndexedReader::open(&path).unwrap();
        assert!(r.messages(&Query::new()).unwrap().next().unwrap().is_none());
        next += 1;
    }
    // Nothing that was there before has changed.
    for (segment, bytes) in &before {
        let path = DirSegments::path_in(&dir.0, PREFIX, *segment);
        assert_eq!(&fs::read(path).unwrap(), bytes, "segment {segment}");
    }

    // And the archive carries on.
    let (segments, found) = DirSegments::attach(&dir.0, PREFIX).unwrap();
    assert!(found.repaired.is_empty(), "sealed files are left alone");
    assert_eq!(found.next_segment, next);
    append(segments, found.next_segment, &input[800..]);
    assert_eq!(read_all(&dir.0), input);
}

#[test]
fn attach_repairs_every_trailing_unfinished_segment() {
    let dir = TempDir::new("trailing");
    let input = samples(1_500, 61);
    let last = append(DirSegments::new(&dir.0, PREFIX), 0, &input);
    assert!(last >= 3);
    let before = snapshot(&dir.0);
    let chunks = |segment: u64| {
        Summary::read(&mut MemSource(&before[&segment]), true)
            .unwrap()
            .unwrap()
            .chunk_indexes
    };
    let cut = |segment: u64, len: u64| {
        fs::OpenOptions::new()
            .write(true)
            .open(DirSegments::path_in(&dir.0, PREFIX, segment))
            .unwrap()
            .set_len(len)
            .unwrap()
    };

    // The newest lost half a chunk. The one before it lost only its
    // summary, as when a repair was never synced before a power cut.
    let newest = chunks(last);
    cut(last, newest[newest.len() - 1].chunk_start_offset + 40);
    let earlier = chunks(last - 1);
    let end = earlier.last().unwrap();
    cut(
        last - 1,
        end.chunk_start_offset + end.chunk_length + end.message_index_length,
    );

    let (_, found) = DirSegments::attach(&dir.0, PREFIX).unwrap();
    assert_eq!(found.segments, (0..=last).collect::<Vec<_>>());
    assert_eq!(found.next_segment, last + 1);
    assert!(found.unreadable.is_empty());
    let repaired: Vec<u64> = found.repaired.iter().map(|(n, _)| *n).collect();
    assert_eq!(repaired, [last, last - 1], "newest first, then back");
    assert_eq!(found.repaired[0].1.torn_bytes, 40);
    assert_eq!(found.repaired[1].1.torn_bytes, 0);

    // The sealed ones were not touched; all of them open; only the torn
    // chunk's messages are gone.
    for segment in 0..=last - 2 {
        let path = DirSegments::path_in(&dir.0, PREFIX, segment);
        assert_eq!(fs::read(path).unwrap(), before[&segment]);
    }
    let all = read_all(&dir.0);
    assert!(all.len() < input.len() && all.len() > input.len() - 200);
    assert_eq!(all, input[..all.len()]);
}

#[test]
fn an_unrecognizable_segment_is_reported_and_left_alone() {
    let dir = TempDir::new("unreadable");
    let input = samples(900, 67);
    let last = append(DirSegments::new(&dir.0, PREFIX), 0, &input[..600]);

    // An unfinished file full of records whose header length took a hit:
    // not a torn start, so repair must refuse it and change nothing.
    let damaged = DirSegments::path_in(&dir.0, PREFIX, last + 1);
    let mut bytes = fs::read(DirSegments::path_in(&dir.0, PREFIX, 0)).unwrap();
    bytes.truncate(bytes.len() * 2 / 3);
    bytes[8 + 4] ^= 1;
    fs::write(&damaged, &bytes).unwrap();
    assert!(repair_file(&damaged).is_err());
    assert_eq!(fs::read(&damaged).unwrap(), bytes);

    // And something that was never an MCAP file at all.
    let foreign = DirSegments::path_in(&dir.0, PREFIX, last + 2);
    fs::write(&foreign, b"test-seg").unwrap();

    let (segments, found) = DirSegments::attach(&dir.0, PREFIX).unwrap();
    let unreadable: Vec<u64> = found.unreadable.iter().map(|(n, _)| *n).collect();
    assert_eq!(unreadable, [last + 2, last + 1]);
    assert!(matches!(found.unreadable[0].1, McapError::BadMagic));
    assert!(found.repaired.is_empty());
    assert_eq!(found.next_segment, last + 3);
    assert_eq!(fs::read(&damaged).unwrap(), bytes);
    assert_eq!(fs::read(&foreign).unwrap(), b"test-seg");

    // Recording goes on in a new segment after them.
    let end = append(segments, found.next_segment, &input[600..]);
    let mut all = Vec::new();
    for segment in (0..=last).chain(last + 3..=end) {
        let mut r = IndexedReader::open(DirSegments::path_in(&dir.0, PREFIX, segment)).unwrap();
        r.messages(&Query::new().order(Order::File))
            .unwrap()
            .for_each(|m| {
                all.push(sample_of(&m));
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(all, input);
}

/// Directory segments that also keep one row per message, twelve bytes
/// each, and store a segment's rows in it as an attachment.
struct WithRows {
    inner: DirSegments,
    rows: Vec<u8>,
}

impl Segments for WithRows {
    type Sink = FileSink;

    fn open(&mut self, segment: u64) -> io::Result<FileSink> {
        self.inner.open(segment)
    }

    fn sealed(&mut self, segment: u64, sink: FileSink) -> io::Result<()> {
        self.inner.sealed(segment, sink)
    }

    fn barrier(&mut self) -> io::Result<()> {
        self.inner.barrier()
    }

    fn wrote(&mut self, _segment: u64, header: &MessageHeader, data: &[u8]) {
        self.rows.extend_from_slice(&header.log_time.to_le_bytes());
        self.rows
            .extend_from_slice(&(data.len() as u32).to_le_bytes());
    }

    fn sealing(&mut self, segment: u64) -> Vec<Attachment<'static>> {
        vec![Attachment {
            log_time: segment,
            create_time: 0,
            name: "rows".into(),
            media_type: "application/octet-stream".into(),
            data: std::mem::take(&mut self.rows).into(),
        }]
    }
}

#[test]
fn an_index_of_the_callers_own_rides_inside_each_segment() {
    let dir = TempDir::new("rows");
    let (channels, ids) = registry();
    let segments = WithRows {
        inner: DirSegments::new(&dir.0, PREFIX),
        rows: Vec::new(),
    };
    let app: Appender = Appender::spawn(segments, channels, opts()).unwrap();
    let input = samples(1_200, 71);
    // Singles and units both pass through the hook.
    for group in input.chunks(7) {
        let (single, unit) = group.split_first().unwrap();
        while app
            .try_append(header(&ids, single), single.data.clone())
            .is_err()
        {
            thread::yield_now();
        }
        let mut entries: Vec<Entry<Vec<u8>>> = unit
            .iter()
            .map(|s| Entry {
                header: header(&ids, s),
                data: s.data.clone(),
            })
            .collect();
        if entries.is_empty() {
            continue;
        }
        loop {
            match app.try_append_unit(entries) {
                Ok(_) => break,
                Err(r) => {
                    entries = r.input;
                    thread::yield_now();
                }
            }
        }
    }
    let last = app.finish(true).unwrap().last_segment;
    assert!(last >= 3);

    let mut total = 0;
    for segment in 0..=last {
        let path = DirSegments::path_in(&dir.0, PREFIX, segment);
        let mut r = IndexedReader::open(&path).unwrap();
        let mut in_file = Vec::new();
        r.messages(&Query::new().order(Order::File))
            .unwrap()
            .for_each(|m| {
                in_file.push((m.log_time, m.data.len() as u32));
                Ok(())
            })
            .unwrap();

        // The rows come back through the summary alone.
        let listed = r.summary().attachment_indexes.clone();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "rows");
        let attachment = r.attachment(&listed[0]).unwrap();
        assert_eq!(attachment.log_time, segment);
        let rows: Vec<(u64, u32)> = attachment
            .data
            .chunks_exact(12)
            .map(|row| {
                (
                    u64::from_le_bytes(row[..8].try_into().unwrap()),
                    u32::from_le_bytes(row[8..].try_into().unwrap()),
                )
            })
            .collect();
        assert_eq!(rows, in_file, "segment {segment}");
        total += rows.len();

        // The attachment sits after every chunk, and the file still reads
        // as plain MCAP elsewhere.
        let chunks = &r.summary().chunk_indexes;
        assert!(
            chunks
                .iter()
                .all(|c| c.chunk_start_offset < listed[0].offset)
        );
        assert_eq!(
            reference_read(&fs::read(&path).unwrap()).len(),
            in_file.len()
        );
    }
    assert_eq!(total, input.len());
    assert_eq!(read_all(&dir.0), input);
}
