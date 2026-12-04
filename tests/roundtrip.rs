mod common;

use std::{borrow::Cow, collections::BTreeMap};

use common::*;
use safe_mcap::{
    Attachment, IndexedReader, LinearReader, McapError, MessageHeader, Metadata, Order, Query,
    ReadOptions, Record, Summary, WriteOptions, Writer,
    io::{MemSource, StreamSource},
};

fn read_linear(file: &[u8]) -> Vec<Sample> {
    let mut r = LinearReader::new(MemSource(file));
    let mut out = Vec::new();
    while let Some(m) = r.next_message().unwrap() {
        out.push(sample_of(&m));
    }
    out
}

fn query(file: &[u8], q: &Query) -> Vec<Sample> {
    let mut r = IndexedReader::new(MemSource(file)).unwrap();
    let mut messages = r.messages(q).unwrap();
    let mut out = Vec::new();
    while let Some(m) = messages.next().unwrap() {
        out.push(sample_of(&m));
    }
    out
}

#[test]
fn every_message_comes_back_in_each_order() {
    let input = samples(3_000, 1);
    for compression in compressions() {
        for chunk_size in [1, 700, 64 << 10, 64 << 20] {
            let opts = WriteOptions::new()
                .compression(compression)
                .chunk_size(chunk_size);
            let file = write(opts, &input);
            let label = format!("{compression:?} chunk {chunk_size}");

            assert_eq!(read_linear(&file), input, "linear, {label}");
            assert_eq!(
                query(&file, &Query::new().order(Order::File)),
                input,
                "file order, {label}"
            );
            let sorted = by_log_time(&input);
            assert_eq!(query(&file, &Query::new()), sorted, "log time, {label}");
            let mut reversed = sorted;
            reversed.reverse();
            assert_eq!(
                query(&file, &Query::new().order(Order::ReverseLogTime)),
                reversed,
                "reverse, {label}"
            );
        }
    }
}

#[test]
fn queries_filter_by_topic_and_time() {
    let input = samples(4_000, 2);
    let file = write(WriteOptions::new().chunk_size(2_000), &input);
    let sorted = by_log_time(&input);
    let (lo, hi) = (sorted[900].log_time, sorted[2_500].log_time);

    let expect = |keep: &dyn Fn(&Sample) -> bool| {
        sorted
            .iter()
            .filter(|s| keep(s))
            .cloned()
            .collect::<Vec<_>>()
    };

    assert_eq!(
        query(&file, &Query::new().topics(["/imu"])),
        expect(&|s| s.topic == "/imu")
    );
    assert_eq!(
        query(&file, &Query::new().topics(["/imu", "/log", "/absent"])),
        expect(&|s| s.topic != "/camera")
    );
    assert_eq!(query(&file, &Query::new().topics(["/absent"])), vec![]);
    assert_eq!(
        query(&file, &Query::new().time_range(lo..hi)),
        expect(&|s| s.log_time >= lo && s.log_time < hi)
    );
    assert_eq!(
        query(&file, &Query::new().time_range(lo..=hi).topics(["/camera"])),
        expect(&|s| s.log_time >= lo && s.log_time <= hi && s.topic == "/camera")
    );
    assert_eq!(
        query(&file, &Query::new().time_range(..lo)),
        expect(&|s| s.log_time < lo)
    );
    assert_eq!(query(&file, &Query::new().time_range(hi..hi)), vec![]);
    assert_eq!(query(&file, &Query::new().time_range(u64::MAX..)), vec![]);

    let mut newest_first = expect(&|s| s.log_time <= hi && s.topic == "/log");
    newest_first.reverse();
    assert_eq!(
        query(
            &file,
            &Query::new()
                .time_range(..=hi)
                .topics(["/log"])
                .order(Order::ReverseLogTime)
        ),
        newest_first
    );
}

#[test]
fn paging_backwards_with_an_exclusive_bound_visits_everything_once() {
    // Unique times, as a caller paging by its own sequence number would have.
    let mut input = samples(1_000, 3);
    for (i, s) in input.iter_mut().enumerate() {
        s.log_time = i as u64 * 3;
    }
    let file = write(WriteOptions::new().chunk_size(3_000), &input);
    let mut r = IndexedReader::new(MemSource(&file)).unwrap();

    let mut seen = Vec::new();
    let mut before = None;
    loop {
        let q = Query::new().order(Order::ReverseLogTime);
        let q = match before {
            Some(t) => q.time_range(..t),
            None => q,
        };
        let mut page = r.messages(&q).unwrap();
        let mut rows = 0;
        while rows < 30 {
            let Some(m) = page.next().unwrap() else { break };
            before = Some(m.log_time);
            seen.push(sample_of(&m));
            rows += 1;
        }
        if rows < 30 {
            break;
        }
    }
    input.reverse();
    assert_eq!(seen, input);
}

#[test]
fn summary_describes_the_file() {
    let input = samples(2_000, 4);
    let file = write(WriteOptions::new().chunk_size(10_000), &input);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    let stats = summary.statistics.clone().unwrap();

    assert_eq!(stats.message_count, 2_000);
    assert_eq!(stats.channel_count, 3);
    assert_eq!(stats.schema_count, 1);
    assert_eq!(stats.chunk_count as usize, summary.chunk_indexes.len());
    assert!(summary.chunk_indexes.len() > 5);
    assert_eq!(
        stats.message_start_time,
        input.iter().map(|s| s.log_time).min().unwrap()
    );
    assert_eq!(
        stats.message_end_time,
        input.iter().map(|s| s.log_time).max().unwrap()
    );
    for channel in summary.channels.values() {
        let count = input.iter().filter(|s| s.topic == channel.topic).count() as u64;
        assert_eq!(stats.channel_message_counts[&channel.id], count);
        assert_eq!(
            summary.schema_of(channel).is_some(),
            channel.topic != "/log"
        );
    }

    // Each chunk index must point at a chunk record and its message indexes.
    for ci in &summary.chunk_indexes {
        let start = ci.chunk_start_offset as usize;
        assert_eq!(file[start], 0x06);
        let mut at = start + ci.chunk_length as usize;
        let end = at + ci.message_index_length as usize;
        let mut indexed = 0;
        for (&channel, &offset) in &ci.message_index_offsets {
            assert_eq!(offset as usize, at);
            let len = u64::from_le_bytes(file[at + 1..at + 9].try_into().unwrap()) as usize;
            match Record::parse(file[at], &file[at + 9..at + 9 + len]).unwrap() {
                Record::MessageIndex(mi) => {
                    assert_eq!(mi.channel_id, channel);
                    indexed += mi.records.len();
                }
                other => panic!("expected a message index, found {other:?}"),
            }
            at += 9 + len;
        }
        assert_eq!(at, end);
        assert!(indexed > 0);
    }
}

#[test]
fn chunks_respect_the_size_and_count_limits() {
    let input = samples(2_000, 5);
    let file = write(WriteOptions::new().chunk_size(4_096), &input);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    let largest_record = input.iter().map(|s| s.data.len() + 31).max().unwrap() as u64;
    assert!(
        largest_record > 4_096,
        "the sample must include an oversized message"
    );
    for ci in &summary.chunk_indexes {
        // Over the target only when a single message is.
        if ci.uncompressed_size > 4_096 {
            let entries: usize = {
                let mut r = IndexedReader::new(MemSource(&file)).unwrap();
                let q = Query::new().time_range(ci.message_start_time..=ci.message_end_time);
                let mut n = 0;
                let mut m = r.messages(&q).unwrap();
                while m.next().unwrap().is_some() {
                    n += 1;
                }
                n
            };
            assert!(entries >= 1);
            assert!(
                ci.uncompressed_size <= largest_record + 400,
                "oversized chunk holds more than one message"
            );
        }
    }

    let file = write(WriteOptions::new().chunk_messages(7), &input);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    assert_eq!(summary.chunk_indexes.len(), 2_000usize.div_ceil(7));
}

#[test]
fn units_are_never_split_across_chunks() {
    let mut w = Writer::new(Vec::new(), WriteOptions::new().chunk_size(1_000)).unwrap();
    let ids = channels(&mut w);
    let (data, cursor) = (ids["/imu"], ids["/log"]);
    let payload = [7u8; 100];
    let mut rng = Rng(6);
    let mut unit_of = BTreeMap::new();
    let mut time = 0u64;
    for unit in 0..200u32 {
        let n = 1 + rng.below(12) as usize;
        let mut entries: Vec<(MessageHeader, &[u8])> = Vec::new();
        for _ in 0..n {
            time += 1;
            unit_of.insert(time, unit);
            entries.push((
                MessageHeader {
                    channel_id: data,
                    sequence: unit,
                    log_time: time,
                    publish_time: 0,
                },
                &payload,
            ));
        }
        time += 1;
        unit_of.insert(time, unit);
        entries.push((
            MessageHeader {
                channel_id: cursor,
                sequence: unit,
                log_time: time,
                publish_time: 0,
            },
            b"cursor",
        ));
        w.write_unit(&entries).unwrap();
    }
    let file = w.into_inner().unwrap();

    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    assert!(summary.chunk_indexes.len() > 20);
    let mut home = BTreeMap::new();
    for (i, ci) in summary.chunk_indexes.iter().enumerate() {
        for t in ci.message_start_time..=ci.message_end_time {
            if let Some(prev) = home.insert(unit_of[&t], i) {
                assert_eq!(
                    prev, i,
                    "unit {} is spread over chunks {prev} and {i}",
                    unit_of[&t]
                );
            }
        }
    }
    assert_eq!(home.len(), 200);

    // A unit naming an unknown channel writes nothing at all.
    let mut w = Writer::new(Vec::new(), WriteOptions::new()).unwrap();
    let ids = channels(&mut w);
    let good = MessageHeader {
        channel_id: ids["/imu"],
        ..Default::default()
    };
    let bad = MessageHeader {
        channel_id: 99,
        ..Default::default()
    };
    assert!(matches!(
        w.write_unit(&[(good, b"a"), (bad, b"b")]),
        Err(McapError::UnknownChannel(99))
    ));
    let file = w.into_inner().unwrap();
    assert_eq!(read_linear(&file), vec![]);
}

#[test]
fn attachments_and_metadata_are_indexed() {
    let mut w = Writer::new(Vec::new(), WriteOptions::new().chunk_size(500)).unwrap();
    let ids = channels(&mut w);
    let header = MessageHeader {
        channel_id: ids["/imu"],
        sequence: 0,
        log_time: 5,
        publish_time: 5,
    };
    w.write_message(&header, b"before").unwrap();
    let attachment = Attachment {
        log_time: 10,
        create_time: 9,
        name: Cow::Borrowed("calibration.bin"),
        media_type: Cow::Borrowed("application/octet-stream"),
        data: Cow::Owned((0..50_000u32).map(|i| i as u8).collect()),
    };
    w.attach(&attachment).unwrap();
    let metadata = Metadata {
        name: "run".into(),
        metadata: [("operator".to_owned(), "ada".to_owned())].into(),
    };
    w.write_metadata(&metadata).unwrap();
    w.write_message(&header, b"after").unwrap();
    let file = w.into_inner().unwrap();

    let mut r = IndexedReader::new(MemSource(&file)).unwrap();
    let summary = r.summary().clone();
    assert_eq!(summary.attachment_indexes.len(), 1);
    assert_eq!(summary.attachment_indexes[0].name, "calibration.bin");
    assert_eq!(summary.attachment_indexes[0].data_size, 50_000);
    assert_eq!(
        r.attachment(&summary.attachment_indexes[0]).unwrap(),
        attachment
    );
    assert_eq!(summary.metadata_indexes.len(), 1);
    assert_eq!(r.metadata(&summary.metadata_indexes[0]).unwrap(), metadata);
    let stats = summary.statistics.unwrap();
    assert_eq!(
        (
            stats.attachment_count,
            stats.metadata_count,
            stats.message_count
        ),
        (1, 1, 2)
    );

    // The linear reader sees them in place, between the messages.
    let mut linear = LinearReader::new(MemSource(&file));
    let mut kinds = Vec::new();
    while let Some(record) = linear.next_record().unwrap() {
        match record {
            Record::Message(m) => kinds.push(String::from_utf8(m.data.to_vec()).unwrap()),
            Record::Attachment(a) => {
                assert_eq!(a, attachment);
                kinds.push("attachment".into());
            }
            Record::Metadata(m) => {
                assert_eq!(m, metadata);
                kinds.push("metadata".into());
            }
            _ => {}
        }
    }
    assert_eq!(kinds, ["attachment", "metadata", "before", "after"]);
}

#[test]
fn unchunked_files_and_streams_read_linearly() {
    let input = samples(500, 7);
    let file = write(WriteOptions::new().use_chunks(false), &input);
    assert_eq!(read_linear(&file), input);
    assert!(matches!(
        IndexedReader::new(MemSource(&file)),
        Err(McapError::NoSummary)
    ));

    let chunked = write(WriteOptions::new().chunk_size(3_000), &input);
    for block in [4096, 1 << 20] {
        let opts = ReadOptions::new().block_size(block).data_crc(true);
        let mut r = LinearReader::with_options(StreamSource::new(&chunked[..]), opts);
        let mut out = Vec::new();
        while let Some(m) = r.next_message().unwrap() {
            out.push(sample_of(&m));
        }
        assert_eq!(out, input);
        assert_eq!(
            r.header().unwrap().library,
            concat!("safe-mcap ", env!("CARGO_PKG_VERSION"))
        );
    }
}

#[test]
fn empty_files_are_valid() {
    let file = write(WriteOptions::new(), &[]);
    assert_eq!(read_linear(&file), vec![]);
    assert_eq!(query(&file, &Query::new()), vec![]);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    assert_eq!(summary.statistics.unwrap().message_count, 0);
    assert_eq!(summary.channels.len(), 3);
}

#[test]
fn schemas_and_channels_are_deduplicated_and_checked() {
    let mut w = Writer::new(Vec::new(), WriteOptions::new()).unwrap();
    let a = w.add_schema("A", "x", b"1").unwrap();
    assert_eq!(w.add_schema("A", "x", b"1").unwrap(), a);
    assert_ne!(w.add_schema("A", "x", b"2").unwrap(), a);
    let none = BTreeMap::new();
    let c = w.add_channel(a, "/t", "json", &none).unwrap();
    assert_eq!(w.add_channel(a, "/t", "json", &none).unwrap(), c);
    assert_ne!(w.add_channel(0, "/t", "json", &none).unwrap(), c);
    assert!(matches!(
        w.add_channel(40, "/u", "json", &none),
        Err(McapError::UnknownSchema(40))
    ));
    let stray = MessageHeader {
        channel_id: 77,
        ..Default::default()
    };
    assert!(matches!(
        w.write_message(&stray, b""),
        Err(McapError::UnknownChannel(77))
    ));
    w.finish().unwrap();
    assert!(matches!(
        w.write_message(&stray, b""),
        Err(McapError::WriterClosed)
    ));
    w.finish().unwrap();
}

#[test]
fn corruption_is_detected_not_misread() {
    let input = samples(400, 8);
    for compression in compressions() {
        let file = write(
            WriteOptions::new()
                .compression(compression)
                .chunk_size(5_000),
            &input,
        );
        let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
        let ci = &summary.chunk_indexes[1];
        let mut bad = file.clone();
        let inside = (ci.chunk_start_offset + ci.chunk_length - 20) as usize;
        bad[inside] ^= 0x55;

        let linear = (|| {
            let mut r = LinearReader::new(MemSource(&bad));
            while r.next_message()?.is_some() {}
            Ok::<_, McapError>(())
        })();
        assert!(
            matches!(
                linear,
                Err(McapError::CrcMismatch { what: "chunk", .. } | McapError::Decompression(_))
            ),
            "{compression:?}: {linear:?}"
        );
        let indexed = (|| {
            let mut r = IndexedReader::new(MemSource(&bad))?;
            let mut m = r.messages(&Query::new())?;
            while m.next()?.is_some() {}
            Ok::<_, McapError>(())
        })();
        assert!(indexed.is_err(), "{compression:?}");

        // The data section CRC catches it too, when asked.
        let whole = (|| {
            let mut r = LinearReader::with_options(
                MemSource(&bad),
                ReadOptions::new().chunk_crc(false).data_crc(true),
            );
            while r.next_record()?.is_some() {}
            Ok::<_, McapError>(())
        })();
        assert!(whole.is_err(), "{compression:?}");
    }

    let file = write(WriteOptions::new(), &input);
    let mut bad = file.clone();
    let at = bad.len() - 60;
    bad[at] ^= 1;
    assert!(matches!(
        Summary::read(&mut MemSource(&bad), true),
        Err(McapError::CrcMismatch {
            what: "summary",
            ..
        })
    ));
    assert!(matches!(
        LinearReader::new(MemSource(&file[1..])).next_record(),
        Err(McapError::BadMagic)
    ));
    assert!(matches!(
        Summary::read(&mut MemSource(&file[..file.len() - 1]), true),
        Err(McapError::BadMagic)
    ));
}

#[test]
fn damaged_input_never_panics() {
    let input = samples(300, 9);
    let mut rng = Rng(10);
    for compression in compressions() {
        let file = write(
            WriteOptions::new()
                .compression(compression)
                .chunk_size(4_000),
            &input,
        );
        for _ in 0..400 {
            let mut bad = file.clone();
            match rng.below(3) {
                0 => {
                    let at = rng.below(bad.len() as u64) as usize;
                    bad[at] = rng.next() as u8;
                }
                1 => bad.truncate(rng.below(bad.len() as u64) as usize),
                _ => {
                    let at = rng.below(bad.len() as u64 - 8) as usize;
                    bad[at..at + 8].copy_from_slice(&rng.next().to_le_bytes());
                }
            }
            let mut r = LinearReader::new(MemSource(&bad));
            while let Ok(Some(_)) = r.next_record() {}
            if let Ok(mut r) = IndexedReader::new(MemSource(&bad)) {
                for order in [Order::LogTime, Order::ReverseLogTime, Order::File] {
                    if let Ok(mut m) = r.messages(&Query::new().order(order)) {
                        while let Ok(Some(_)) = m.next() {}
                    }
                }
            }
            let _ = safe_mcap::recover(MemSource(&bad));
        }
    }
}
