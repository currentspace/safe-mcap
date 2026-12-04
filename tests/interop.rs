//! Cross-checks against the reference `mcap` crate, in both directions.

mod common;

use std::{borrow::Cow, collections::BTreeMap, io::Cursor};

use common::*;
use safe_mcap::{
    Attachment, Compression, IndexedReader, LinearReader, Metadata, Order, Query, Summary,
    WriteOptions, Writer, io::MemSource,
};

#[test]
fn reference_reader_accepts_our_files() {
    let input = samples(3_000, 21);
    for compression in compressions() {
        for chunk_size in [900, 64 << 10] {
            let mut w = Writer::new(
                Vec::new(),
                WriteOptions::new()
                    .compression(compression)
                    .chunk_size(chunk_size)
                    .profile("test"),
            )
            .unwrap();
            let ids = channels(&mut w);
            for (i, s) in input.iter().enumerate() {
                let header = safe_mcap::MessageHeader {
                    channel_id: ids[&s.topic],
                    sequence: s.sequence,
                    log_time: s.log_time,
                    publish_time: s.publish_time,
                };
                w.write_message(&header, &s.data).unwrap();
                if i == 1_000 {
                    w.attach(&Attachment {
                        log_time: 3,
                        create_time: 4,
                        name: Cow::Borrowed("notes.txt"),
                        media_type: Cow::Borrowed("text/plain"),
                        data: Cow::Borrowed(b"hello"),
                    })
                    .unwrap();
                    w.write_metadata(&Metadata {
                        name: "run".into(),
                        metadata: [("k".to_owned(), "v".to_owned())].into(),
                    })
                    .unwrap();
                }
            }
            let file = w.into_inner().unwrap();
            let label = format!("{compression:?} chunk {chunk_size}");

            assert_eq!(reference_read(&file), input, "{label}");

            // The reference reader checks our summary CRC and offsets here.
            let theirs = mcap::Summary::read(&file).unwrap().unwrap();
            let ours = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
            let (stats, ref_stats) = (
                ours.statistics.clone().unwrap(),
                theirs.stats.clone().unwrap(),
            );
            assert_eq!(ref_stats.message_count, 3_000, "{label}");
            assert_eq!(ref_stats.chunk_count, stats.chunk_count, "{label}");
            assert_eq!(
                ref_stats.channel_message_counts, stats.channel_message_counts,
                "{label}"
            );
            assert_eq!(
                ref_stats.message_start_time, stats.message_start_time,
                "{label}"
            );
            assert_eq!(
                ref_stats.message_end_time, stats.message_end_time,
                "{label}"
            );
            assert_eq!(
                theirs.chunk_indexes.len(),
                ours.chunk_indexes.len(),
                "{label}"
            );
            assert_eq!(theirs.attachment_indexes.len(), 1, "{label}");
            assert_eq!(theirs.metadata_indexes.len(), 1, "{label}");
            assert_eq!(theirs.channels.len(), 3, "{label}");
            assert_eq!(theirs.schemas.len(), 1, "{label}");
            for (theirs, ours) in theirs.chunk_indexes.iter().zip(&ours.chunk_indexes) {
                assert_eq!(theirs.chunk_start_offset, ours.chunk_start_offset);
                assert_eq!(theirs.chunk_length, ours.chunk_length);
                assert_eq!(theirs.message_index_offsets, ours.message_index_offsets);
                assert_eq!(theirs.message_index_length, ours.message_index_length);
                assert_eq!(theirs.uncompressed_size, ours.uncompressed_size);
                assert_eq!(theirs.compressed_size, ours.compressed_size);
                assert_eq!(theirs.message_start_time, ours.message_start_time);
                assert_eq!(theirs.message_end_time, ours.message_end_time);
            }

            // Their index-driven read of each chunk must find every message
            // our message indexes list.
            let mut via_index = 0;
            for ci in &theirs.chunk_indexes {
                for (_channel, entries) in theirs.read_message_indexes(&file, ci).unwrap() {
                    for entry in entries {
                        let m = theirs.seek_message(&file, ci, &entry).unwrap();
                        assert_eq!(m.log_time, entry.log_time);
                        via_index += 1;
                    }
                }
            }
            assert_eq!(via_index, 3_000, "{label}");
        }
    }
}

#[test]
fn we_read_reference_files() {
    let input = samples(3_000, 22);
    let cases: Vec<(Option<mcap::Compression>, Compression)> = vec![
        (None, Compression::None),
        #[cfg(feature = "lz4")]
        (Some(mcap::Compression::Lz4), Compression::Lz4),
        #[cfg(feature = "zstd")]
        (Some(mcap::Compression::Zstd), Compression::Zstd),
    ];
    for (theirs, ours) in cases {
        for chunk_size in [900u64, 64 << 10] {
            let opts = mcap::WriteOptions::new()
                .compression(theirs)
                .chunk_size(Some(chunk_size));
            let mut w = opts.create(Cursor::new(Vec::new())).unwrap();
            let schema = w.add_schema("Blob", "jsonschema", b"{}").unwrap();
            let ids: BTreeMap<&str, u16> = TOPICS
                .iter()
                .map(|t| {
                    (
                        *t,
                        w.add_channel(schema, t, "json", &BTreeMap::new()).unwrap(),
                    )
                })
                .collect();
            for s in &input {
                let header = mcap::records::MessageHeader {
                    channel_id: ids[s.topic.as_str()],
                    sequence: s.sequence,
                    log_time: s.log_time,
                    publish_time: s.publish_time,
                };
                w.write_to_known_channel(&header, &s.data).unwrap();
            }
            w.attach(&mcap::Attachment {
                log_time: 1,
                create_time: 2,
                name: "a.bin".into(),
                media_type: "application/octet-stream".into(),
                data: Cow::Borrowed(&[1, 2, 3]),
            })
            .unwrap();
            w.write_metadata(&mcap::records::Metadata {
                name: "m".into(),
                metadata: [("k".to_owned(), "v".to_owned())].into(),
            })
            .unwrap();
            w.finish().unwrap();
            let file = w.into_inner().into_inner();
            let label = format!("{ours:?} chunk {chunk_size}");

            let mut linear = LinearReader::with_options(
                MemSource(&file),
                safe_mcap::ReadOptions::new().data_crc(true),
            );
            let mut got = Vec::new();
            while let Some(m) = linear.next_message().unwrap() {
                got.push(sample_of(&m));
            }
            assert_eq!(got, input, "linear, {label}");

            let mut r = IndexedReader::new(MemSource(&file)).unwrap();
            for (order, mut want) in [
                (Order::File, input.clone()),
                (Order::LogTime, by_log_time(&input)),
                (Order::ReverseLogTime, by_log_time(&input)),
            ] {
                if order == Order::ReverseLogTime {
                    want.reverse();
                }
                let mut got = Vec::new();
                let mut messages = r.messages(&Query::new().order(order)).unwrap();
                while let Some(m) = messages.next().unwrap() {
                    got.push(sample_of(&m));
                }
                assert_eq!(got, want, "{order:?}, {label}");
            }
            let mut got = Vec::new();
            r.messages(&Query::new().topics(["/camera"]))
                .unwrap()
                .for_each(|m| {
                    got.push(sample_of(&m));
                    Ok(())
                })
                .unwrap();
            let want: Vec<_> = by_log_time(&input)
                .into_iter()
                .filter(|s| s.topic == "/camera")
                .collect();
            assert_eq!(got, want, "topic, {label}");

            let summary = r.summary().clone();
            assert_eq!(summary.statistics.as_ref().unwrap().message_count, 3_000);
            let a = r.attachment(&summary.attachment_indexes[0]).unwrap();
            assert_eq!(
                (a.name.as_ref(), a.data.as_ref()),
                ("a.bin", &[1u8, 2, 3][..])
            );
            let m = r.metadata(&summary.metadata_indexes[0]).unwrap();
            assert_eq!(m.name, "m");

            // Recovery's rebuilt summary must agree with the one they wrote.
            let rec = safe_mcap::recover(MemSource(&file)).unwrap();
            assert!(rec.is_sealed(), "{label}");
            assert!(rec.gaps().is_empty(), "{label}");
            let rebuilt = rec.summary();
            assert_eq!(rebuilt.chunk_indexes, summary.chunk_indexes, "{label}");
            assert_eq!(rebuilt.channels, summary.channels, "{label}");
            assert_eq!(rebuilt.schemas, summary.schemas, "{label}");
            assert_eq!(
                rebuilt.attachment_indexes, summary.attachment_indexes,
                "{label}"
            );
            assert_eq!(
                rebuilt.metadata_indexes, summary.metadata_indexes,
                "{label}"
            );
            assert_eq!(rebuilt.statistics, summary.statistics, "{label}");
        }
    }
}
