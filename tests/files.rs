//! Real files through each backend. With the `io-uring` feature the ring
//! backend runs everywhere; which kernel mechanism it gets depends on the
//! host, and `SAFE_MCAP_EXPECT` (`io_uring` or `poll`) pins it down in CI.

mod common;

use std::fs::File;

use common::*;
use safe_mcap::{
    IndexedReader, LinearReader, Order, Query, ReadOptions, WriteOptions, Writer,
    io::{Backend, FileSink, FileSource, Sink, Source},
    recover,
};

fn expected_backend() -> Option<Backend> {
    match std::env::var("SAFE_MCAP_EXPECT").ok()?.as_str() {
        "io_uring" => Some(Backend::IoUring),
        "poll" => Some(Backend::Poll),
        "std" => Some(Backend::Std),
        other => panic!("unknown SAFE_MCAP_EXPECT={other}"),
    }
}

fn drain_indexed<S: Source>(src: S, read_ahead: usize, order: Order) -> Vec<Sample> {
    let mut r =
        IndexedReader::with_options(src, ReadOptions::new().read_ahead(read_ahead)).unwrap();
    let mut out = Vec::new();
    let mut m = r.messages(&Query::new().order(order)).unwrap();
    while let Some(msg) = m.next().unwrap() {
        out.push(sample_of(&msg));
    }
    out
}

fn drain_linear<S: Source>(src: S, block: usize, read_ahead: usize) -> Vec<Sample> {
    let opts = ReadOptions::new()
        .block_size(block)
        .read_ahead(read_ahead)
        .data_crc(true);
    let mut r = LinearReader::with_options(src, opts);
    let mut out = Vec::new();
    while let Some(msg) = r.next_message().unwrap() {
        out.push(sample_of(&msg));
    }
    out
}

#[test]
fn files_round_trip_through_every_backend() {
    let dir = TempDir::new("files");
    let input = samples(20_000, 51);
    let sorted = by_log_time(&input);

    for (name, make) in [
        (
            "auto",
            FileSink::create as fn(std::path::PathBuf) -> std::io::Result<FileSink>,
        ),
        ("std", FileSink::create_std),
    ] {
        let path = dir.path(&format!("{name}.mcap"));
        let sink = make(path.clone()).unwrap();
        let backend = sink.backend();
        eprintln!("write backend for {name}: {backend:?}");
        if name == "std" {
            assert_eq!(backend, Backend::Std);
        } else if let Some(want) = expected_backend() {
            assert_eq!(backend, want);
        }
        // Small buffers, so the sink sees thousands of writes and its
        // in-flight limit is exercised.
        let opts = WriteOptions::new().chunk_size(8_000).write_buffer(0);
        write_to(sink, opts, &input);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(reference_read(&bytes), input, "{name}");

        let auto = FileSource::open(&path).unwrap();
        eprintln!("read backend: {:?}", auto.backend());
        if let Some(want) = expected_backend() {
            assert_eq!(auto.backend(), want);
        }
        assert_eq!(drain_indexed(auto, 32, Order::LogTime), sorted, "{name}");
        assert_eq!(
            drain_indexed(FileSource::open(&path).unwrap(), 1, Order::File),
            input,
            "{name}"
        );
        assert_eq!(
            drain_indexed(File::open(&path).unwrap(), 8, Order::File),
            input,
            "{name}"
        );
        let mut reversed = sorted.clone();
        reversed.reverse();
        assert_eq!(
            drain_indexed(FileSource::open(&path).unwrap(), 4, Order::ReverseLogTime),
            reversed,
            "{name}"
        );

        // Blocks far smaller than a chunk, and far larger than the file.
        assert_eq!(
            drain_linear(FileSource::open(&path).unwrap(), 4096, 16),
            input,
            "{name}"
        );
        assert_eq!(
            drain_linear(FileSource::open(&path).unwrap(), 64 << 20, 2),
            input,
            "{name}"
        );
        assert_eq!(
            drain_linear(File::open(&path).unwrap(), 30_000, 3),
            input,
            "{name}"
        );

        let rec = recover(FileSource::open(&path).unwrap()).unwrap();
        assert!(rec.is_sealed() && rec.gaps().is_empty());
        assert_eq!(rec.file_len(), bytes.len() as u64);
    }

    // Both backends must produce the same bytes.
    assert_eq!(
        std::fs::read(dir.path("auto.mcap")).unwrap(),
        std::fs::read(dir.path("std.mcap")).unwrap()
    );

    let mut opened = LinearReader::open(dir.path("auto.mcap")).unwrap();
    let mut n = 0;
    while opened.next_message().unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, input.len());
    assert!(
        matches!(FileSource::open(dir.path("absent.mcap")), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
    );
    assert!(FileSink::create(dir.path("no/such/dir/x.mcap")).is_err());
}

#[test]
fn sinks_report_pending_bytes_and_append_in_place() {
    let dir = TempDir::new("sinks");
    for (name, std_only) in [("auto", false), ("std", true)] {
        let path = dir.path(&format!("{name}.bin"));
        let mut sink = if std_only {
            FileSink::create_std(&path)
        } else {
            FileSink::create(&path)
        }
        .unwrap();
        let mut total = 0u64;
        let mut spare = Vec::new();
        for i in 0..500u32 {
            let mut buf = std::mem::take(&mut spare);
            buf.clear();
            buf.resize(1_000 + (i as usize % 7) * 3_000, i as u8);
            total += buf.len() as u64;
            spare = sink.write(buf).unwrap();
            assert!(sink.pending().unwrap() <= total);
        }
        sink.flush().unwrap();
        assert_eq!(sink.pending().unwrap(), 0);
        // Flushed bytes are visible to any other reader of the file.
        assert_eq!(std::fs::metadata(&path).unwrap().len(), total);
        sink.sync().unwrap();
        drop(sink);

        let bytes = std::fs::read(&path).unwrap();
        let mut at = 0;
        for i in 0..500u32 {
            let len = 1_000 + (i as usize % 7) * 3_000;
            assert!(
                bytes[at..at + len].iter().all(|&b| b == i as u8),
                "{name}: write {i} landed wrong"
            );
            at += len;
        }

        // Reopen, cut back, and continue from the cut.
        let keep = total - 12_345;
        let mut sink = if std_only {
            FileSink::append_std(&path, keep)
        } else {
            FileSink::append(&path, keep)
        }
        .unwrap();
        sink.write(vec![0xEE; 5_000]).unwrap();
        sink.write(vec![0xDD; 10]).unwrap();
        sink.flush().unwrap();
        drop(sink);
        let after = std::fs::read(&path).unwrap();
        assert_eq!(after.len() as u64, keep + 5_010, "{name}");
        assert_eq!(after[..keep as usize], bytes[..keep as usize], "{name}");
        assert!(
            after[keep as usize..keep as usize + 5_000]
                .iter()
                .all(|&b| b == 0xEE),
            "{name}"
        );
        assert!(
            after[keep as usize + 5_000..].iter().all(|&b| b == 0xDD),
            "{name}"
        );
    }
}

#[test]
fn a_writer_dropped_without_finish_still_seals_its_file() {
    let dir = TempDir::new("drop");
    let path = dir.path("dropped.mcap");
    let input = samples(2_000, 52);
    {
        let mut w = Writer::create(&path, WriteOptions::new().chunk_size(10_000)).unwrap();
        let ids = channels(&mut w);
        for s in &input {
            let header = safe_mcap::MessageHeader {
                channel_id: ids[&s.topic],
                sequence: s.sequence,
                log_time: s.log_time,
                publish_time: s.publish_time,
            };
            w.write_message(&header, &s.data).unwrap();
        }
    }
    assert_eq!(reference_read(&std::fs::read(&path).unwrap()), input);
}

#[test]
fn reads_past_the_end_come_back_short() {
    let dir = TempDir::new("short");
    let path = dir.path("ten.bin");
    std::fs::write(&path, b"0123456789").unwrap();
    for mut src in [
        FileSource::open(&path).unwrap(),
        FileSource::Std(File::open(&path).unwrap()),
    ] {
        assert_eq!(src.size().unwrap(), 10);
        let recycled = vec![0xAA; 100];
        assert_eq!(src.start_read(3, 4, recycled).wait().unwrap(), b"3456");
        assert_eq!(src.start_read(8, 50, Vec::new()).wait().unwrap(), b"89");
        assert_eq!(src.start_read(10, 5, Vec::new()).wait().unwrap(), b"");
        assert_eq!(src.start_read(500, 5, Vec::new()).wait().unwrap(), b"");
        assert_eq!(src.start_read(0, 0, Vec::new()).wait().unwrap(), b"");
        // Many in flight at once, collected out of order.
        let mut reads: Vec<_> = (0..10u64)
            .map(|i| (i, src.start_read(i, 1, Vec::new())))
            .collect();
        reads.reverse();
        for (i, read) in reads {
            assert_eq!(read.wait().unwrap(), [b'0' + i as u8]);
        }
    }
}
