//! Files cut short by a crash, damaged in the middle, or reopened to append.

mod common;

use common::*;
use safe_mcap::{
    IndexedReader, McapError, MessageHeader, Query, ReadOptions, Summary, WriteOptions, Writer,
    io::{MemSource, Sink},
    recover,
    recover::repair_file,
};

fn read_with(file: &[u8], summary: Summary) -> Vec<Sample> {
    let mut r = IndexedReader::with_summary(MemSource(file), summary, ReadOptions::new());
    let mut out = Vec::new();
    let mut m = r
        .messages(&Query::new().order(safe_mcap::Order::File))
        .unwrap();
    while let Some(msg) = m.next().unwrap() {
        out.push(sample_of(&msg));
    }
    out
}

/// A sink that keeps everything, so a test can look at the file at any point.
#[derive(Default)]
struct Tape(Vec<u8>);

impl Sink for Tape {
    fn write(&mut self, buf: Vec<u8>) -> std::io::Result<Vec<u8>> {
        self.0.extend_from_slice(&buf);
        Ok(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Writes `input` one chunk-flush at a time and records, after each message,
/// how long the file was once that message's chunk had been written.
fn write_tracking(opts: WriteOptions, input: &[Sample]) -> (Vec<u8>, Vec<u64>) {
    let mut w = Writer::new(Tape::default(), opts.write_buffer(0)).unwrap();
    let ids = channels(&mut w);
    // ends[i] = file length once message i is in a closed, written chunk.
    let mut ends = vec![u64::MAX; input.len()];
    let mut open_from = 0;
    for (i, s) in input.iter().enumerate() {
        let before = w.chunk_indexes().len();
        let header = MessageHeader {
            channel_id: ids[&s.topic],
            sequence: s.sequence,
            log_time: s.log_time,
            publish_time: s.publish_time,
        };
        w.write_message(&header, &s.data).unwrap();
        if w.chunk_indexes().len() > before {
            // Chunks closed. If the open chunk is empty, message i went with them.
            let through = if w.open_chunk_len() == 0 { i + 1 } else { i };
            let end = w.written_len().unwrap();
            for e in &mut ends[open_from..through] {
                *e = end;
            }
            open_from = through;
        }
    }
    let file = w.into_inner().unwrap().0;
    (file, ends)
}

#[test]
fn every_truncation_recovers_to_the_last_whole_chunk() {
    let input = samples(260, 31);
    for compression in compressions() {
        let opts = WriteOptions::new()
            .compression(compression)
            .chunk_size(2_500);
        let (file, ends) = write_tracking(opts.clone(), &input);
        let sealed = recover(MemSource(&file)).unwrap();
        assert!(sealed.is_sealed());
        let data_end = sealed.valid_len() as usize;

        // Cut at every byte through the last chunks, their indexes, the
        // DataEnd record, the summary and the footer, plus a spread earlier.
        let chunks = &Summary::read(&mut MemSource(&file), true)
            .unwrap()
            .unwrap()
            .chunk_indexes;
        let dense_from = chunks[chunks.len() - 2].chunk_start_offset as usize;
        let cuts: Vec<usize> = (60..dense_from)
            .step_by(53)
            .chain(dense_from..file.len())
            .collect();
        for cut in cuts {
            let torn = &file[..cut];
            let rec = recover(MemSource(torn)).unwrap();
            assert!(!rec.is_sealed(), "{compression:?} cut {cut}");
            assert!(rec.valid_len() as usize <= cut);
            assert_eq!(rec.torn_bytes(), cut as u64 - rec.valid_len());
            assert!(rec.gaps().is_empty());

            // Exactly the messages whose chunk was completely written survive.
            let whole = if cut >= data_end {
                input.len()
            } else {
                // A chunk counts once the chunk record itself is whole, even
                // if its message indexes are torn: those are rebuilt.
                let s = rec.summary();
                s.statistics.as_ref().unwrap().message_count as usize
            };
            let expected = &input[..whole];
            let survivors = ends.iter().filter(|&&e| e as usize <= cut).count();
            assert!(
                whole >= survivors,
                "{compression:?} cut {cut}: lost a fully written chunk"
            );
            assert_eq!(
                read_with(torn, rec.summary().clone()),
                expected,
                "{compression:?} cut {cut}"
            );

            // Resume: keep the whole part, add more, finish.
            let valid = rec.valid_len() as usize;
            let mut resumed = Writer::resume(torn[..valid].to_vec(), rec, opts.clone()).unwrap();
            let extra = samples(40, cut as u64);
            let topic_ids: std::collections::BTreeMap<String, u16> = resumed
                .channels()
                .iter()
                .map(|c| (c.topic.clone(), c.id))
                .collect();
            if cut % 3 == 0 && topic_ids.len() == 3 {
                for s in &extra {
                    let header = MessageHeader {
                        channel_id: topic_ids[&s.topic],
                        sequence: s.sequence,
                        log_time: s.log_time,
                        publish_time: s.publish_time,
                    };
                    resumed.write_message(&header, &s.data).unwrap();
                }
                let fixed = resumed.into_inner().unwrap();
                let mut want = expected.to_vec();
                want.extend(extra);
                assert_eq!(reference_read(&fixed), want, "{compression:?} cut {cut}");
                check_sealed(&fixed, want.len(), compression, cut);
            } else {
                let fixed = resumed.into_inner().unwrap();
                assert_eq!(
                    reference_read(&fixed),
                    expected,
                    "{compression:?} cut {cut}"
                );
                check_sealed(&fixed, expected.len(), compression, cut);
            }
        }
    }
}

/// A repaired file must satisfy both this crate and the reference reader,
/// including every checksum and every message index.
fn check_sealed(file: &[u8], messages: usize, compression: safe_mcap::Compression, cut: usize) {
    let label = format!("{compression:?} cut {cut}");
    let theirs = mcap::Summary::read(file).unwrap().unwrap();
    assert_eq!(
        theirs.stats.as_ref().unwrap().message_count as usize,
        messages,
        "{label}"
    );
    let mut via_index = 0;
    for ci in &theirs.chunk_indexes {
        for (_, entries) in theirs.read_message_indexes(file, ci).unwrap() {
            via_index += entries.len();
        }
    }
    assert_eq!(
        via_index, messages,
        "{label}: message indexes do not cover every message"
    );

    let mut linear =
        safe_mcap::LinearReader::with_options(MemSource(file), ReadOptions::new().data_crc(true));
    let mut n = 0;
    while linear.next_message().unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, messages, "{label}");
    let again = recover(MemSource(file)).unwrap();
    assert!(again.is_sealed(), "{label}");
    assert_eq!(
        again.summary().chunk_indexes,
        Summary::read(&mut MemSource(file), true)
            .unwrap()
            .unwrap()
            .chunk_indexes,
        "{label}"
    );
}

#[test]
fn interior_damage_is_a_gap_and_the_rest_survives() {
    let input = samples(600, 32);
    for compression in compressions() {
        let (file, _) = write_tracking(
            WriteOptions::new()
                .compression(compression)
                .chunk_size(3_000),
            &input,
        );
        let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
        let victim = &summary.chunk_indexes[summary.chunk_indexes.len() / 2];
        let mut bad = file.clone();
        bad[(victim.chunk_start_offset + victim.chunk_length - 9) as usize] ^= 0xFF;

        let rec = recover(MemSource(&bad)).unwrap();
        assert_eq!(rec.gaps().len(), 1, "{compression:?}");
        assert_eq!(rec.gaps()[0].offset, victim.chunk_start_offset);
        assert_eq!(rec.gaps()[0].length, victim.chunk_length);
        assert!(matches!(
            rec.gaps()[0].error,
            McapError::CrcMismatch { what: "chunk", .. } | McapError::Decompression(_)
        ));
        assert_eq!(
            rec.summary().chunk_indexes.len(),
            summary.chunk_indexes.len() - 1
        );

        let lost: Vec<Sample> = {
            let only = Summary {
                chunk_indexes: vec![victim.clone()],
                ..summary.clone()
            };
            read_with(&file, only)
        };
        assert!(!lost.is_empty());
        let survived = read_with(&bad, rec.summary().clone());
        assert_eq!(survived.len(), input.len() - lost.len(), "{compression:?}");
        let mut want = input.clone();
        want.retain(|s| !lost.contains(s));
        assert_eq!(survived, want, "{compression:?}");
        // The damaged bytes are still there for whoever investigates.
        assert_eq!(rec.file_len(), file.len() as u64);
    }
}

#[test]
fn a_finished_file_can_be_reopened_and_extended() {
    let first = samples(300, 33);
    let opts = WriteOptions::new().chunk_size(4_000);
    let file = write(opts.clone(), &first);
    let rec = recover(MemSource(&file)).unwrap();
    assert!(rec.is_sealed());
    assert_eq!(rec.torn_bytes(), 0);

    let keep = rec.valid_len() as usize;
    let mut w = Writer::resume(file[..keep].to_vec(), rec, opts).unwrap();
    let ids: std::collections::BTreeMap<String, u16> = w
        .channels()
        .iter()
        .map(|c| (c.topic.clone(), c.id))
        .collect();
    // Registering the same definitions again yields the ids already in use.
    assert_eq!(channels(&mut w), ids);
    let new_topic = w
        .add_channel(0, "/new", "json", &Default::default())
        .unwrap();
    assert!(!ids.values().any(|&id| id == new_topic));

    let second = samples(200, 34);
    for s in &second {
        let header = MessageHeader {
            channel_id: ids[&s.topic],
            sequence: s.sequence,
            log_time: s.log_time,
            publish_time: s.publish_time,
        };
        w.write_message(&header, &s.data).unwrap();
    }
    let file = w.into_inner().unwrap();
    let mut want = first;
    want.extend(second);
    assert_eq!(reference_read(&file), want);
    check_sealed(&file, 500, safe_mcap::Compression::default(), 0);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    assert_eq!(summary.channels.len(), 4);
}

#[test]
fn repair_file_seals_a_torn_file_in_place() {
    let dir = TempDir::new("repair");
    let input = samples(500, 35);
    let (file, _) = write_tracking(WriteOptions::new().chunk_size(3_000), &input);
    let summary = Summary::read(&mut MemSource(&file), true).unwrap().unwrap();
    let last = summary.chunk_indexes.last().unwrap();

    // Torn in the middle of the last chunk.
    let path = dir.path("torn.mcap");
    std::fs::write(
        &path,
        &file[..(last.chunk_start_offset + last.chunk_length / 2) as usize],
    )
    .unwrap();
    let report = repair_file(&path).unwrap();
    assert!(!report.was_sealed);
    assert_eq!(report.torn_bytes, last.chunk_length / 2);
    assert!(report.gaps.is_empty());
    let fixed = std::fs::read(&path).unwrap();
    let got = reference_read(&fixed);
    assert_eq!(got.len() as u64, report.messages);
    assert_eq!(got[..], input[..got.len()]);
    assert!(got.len() < input.len() && got.len() > input.len() - 60);

    // Running it again changes nothing.
    let again = repair_file(&path).unwrap();
    assert!(again.was_sealed);
    assert_eq!(std::fs::read(&path).unwrap(), fixed);

    // Cut off inside its header, as when the writer died creating it:
    // there is nothing to recover, so it becomes a valid file with nothing
    // in it.
    let stub = dir.path("stub.mcap");
    std::fs::write(&stub, &file[..12]).unwrap();
    let report = repair_file(&stub).unwrap();
    assert!(!report.was_sealed);
    assert_eq!((report.torn_bytes, report.messages), (12, 0));
    assert!(reference_read(&std::fs::read(&stub).unwrap()).is_empty());
    assert!(repair_file(&stub).unwrap().was_sealed);

    // Anything else that is not an MCAP file is refused and not touched.
    for (foreign, short) in [(&b"not an mcap file at all"[..], false), (b"hello", true)] {
        std::fs::write(&stub, foreign).unwrap();
        let error = repair_file(&stub).unwrap_err();
        if short {
            assert!(matches!(error, McapError::UnexpectedEof));
        } else {
            assert!(matches!(error, McapError::BadMagic));
        }
        assert_eq!(std::fs::read(&stub).unwrap(), foreign);
    }
}
