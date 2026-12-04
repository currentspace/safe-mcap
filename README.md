# safe-mcap

An [MCAP](https://mcap.dev) reader and writer in Rust with no `unsafe` code of its own, pure-Rust compression, and io_uring file I/O on Linux.

- `Writer`: chunked, indexed, compressed files, with every checksum the format defines.
- `IndexedReader`: messages by time range and topic, oldest-first, newest-first or in file order, reading only the chunks a query needs.
- `LinearReader`: a file or a stream, front to back.
- `Appender`: a writer on its own thread behind a bounded queue, for callers that must never wait on storage.
- `recover`: examine, read, continue or seal a file that was cut short.

Files are standard MCAP. The test suite writes files and reads them back with the reference `mcap` crate, and the reverse, for every compression scheme.

## Use

```rust
use safe_mcap::{IndexedReader, MessageHeader, Order, Query, WriteOptions, Writer};

let mut writer = Writer::create("run.mcap", WriteOptions::new())?;
let schema = writer.add_schema("Reading", "jsonschema", br#"{"type":"object"}"#)?;
let channel = writer.add_channel(schema, "/temperature", "json", &Default::default())?;
writer.write_message(
    &MessageHeader { channel_id: channel, sequence: 0, log_time: 1, publish_time: 1 },
    br#"{"celsius":21.5}"#,
)?;
writer.finish()?;

let mut reader = IndexedReader::open("run.mcap")?;
let query = Query::new().topics(["/temperature"]).time_range(..=100).order(Order::ReverseLogTime);
let mut messages = reader.messages(&query)?;
while let Some(message) = messages.next()? {
    println!("{} {} bytes", message.log_time, message.data.len());
}
```

`examples/archive.rs` is a longer, self-checking example: many producers, atomic batches with a replication cursor, paging newest-first across sealed segments and the one being written, eject, and recovery after the storage is pulled mid-write.

## Features and what they pull in

| Feature | Default | Adds | Dependency crates on Linux |
|---|---|---|---|
| `lz4` | yes | LZ4 frame compression (`lz4_flex` in its `forbid(unsafe_code)` mode) | 2 |
| `zstd` | yes | Zstandard compression (`ruzstd`) | 1 |
| `io-uring` | yes | `io::ring`: io_uring file I/O, with an epoll fallback (`compio`) | about 50 |

This crate is `#![forbid(unsafe_code)]`. "No unsafe anywhere" is not achievable for the dependencies, and the features differ a lot in how close they come:

- With `default-features = false, features = ["lz4", "zstd"]` there are three dependencies, all pure Rust. `ruzstd` has a few dozen lines of `unsafe` in its decode buffer; `twox-hash` (checksums for LZ4 frames) has some as well.
- `io-uring` cannot be safe all the way down. A ring is memory shared with the kernel, and the crates that map it and issue the system calls (`io-uring`, `rustix`, `libc`, `compio-driver` and others) are mostly `unsafe` by nature. Of the 53 crates in the default dependency tree, 44 contain `unsafe`.

No feature links a C library.

## Storage backends

Readers and writers reach storage through two small traits, `io::Source` and `io::Sink`, that move owned buffers. `FileSource::open` and `FileSink::create` choose the best backend available:

| Backend | When | How |
|---|---|---|
| `IoUring` | Linux with a usable ring | One I/O thread per file driving a ring. Reads are kept in flight ahead of the consumer; writes are queued while the caller compresses the next chunk. |
| `Poll` | `io-uring` feature, but no ring (old kernel, seccomp, container policy, or not Linux) | Same thread, with epoll or kqueue for wakeups and a thread pool for the file calls. |
| `Std` | `io-uring` feature off | Blocking calls on the caller's thread. |

epoll alone cannot do file I/O: regular files always report ready, so reads and writes still block. That is why the fallback pairs it with a thread pool, and why io_uring is the first choice.

The ring helps when I/O is the bottleneck and not otherwise. One run on Linux 7.0 in a Docker Desktop VM (16 cores, 1 GiB of 4 KiB messages, page cache dropped before each read; indicative, not a rigorous benchmark):

| | Blocking | io_uring |
|---|---|---|
| Write, uncompressed | 1379 MiB/s | 1659 MiB/s |
| Indexed read, uncompressed, 16 chunks in flight | 1946 MiB/s | 3512 MiB/s |
| Linear read, uncompressed | 2731 MiB/s | 3050 MiB/s |
| Write, LZ4 | 420 MiB/s | 432 MiB/s |
| Indexed read, LZ4 | 826 MiB/s | 877 MiB/s |
| Write, Zstandard | 118 MiB/s | 119 MiB/s |
| Indexed read, Zstandard | 389 MiB/s | 399 MiB/s |

With compression on, the pure-Rust codecs set the pace, and Zstandard writing in particular is several times slower than the C library would be (`ruzstd` implements only its fastest level). Use `Compression::Lz4` when write throughput matters more than the last tenth of ratio. `cargo run --release --example bench` reproduces the table.

## Appending without waiting

`Appender::try_append` either takes a message into a bounded in-memory queue or returns it with a reason (`Full`, `TooLarge`, `UnknownChannel`, `Closing`, `Failed`). It never waits on storage. One writer thread drains the queue.

A message passes three milestones, reported separately:

- **Admitted**: in the queue. `try_append` returns a sequence number.
- **Readable**: the chunk holding it is completely written. `Status::readable_seq` is the highest sequence number for which that is true, and `Appender::live` gives readers an index of exactly those chunks.
- **Synced**: covered by a durability barrier. This happens only in `finish(true)`. Appending, idling, rotating and dropping handles never sync.

A chunk is written when it fills, never because time passed, so admitted messages can stay in memory indefinitely on a quiet stream. `try_append_unit` writes several messages into one chunk, so after a crash either all of them are in the file or none are.

Output is a series of segments, each a complete MCAP file once sealed. `Segments` is the trait that says where they go and what a durability barrier means; `DirSegments` puts them in a directory.

`DirSegments` never writes to a file that exists: a segment is created exclusively, and a number that is taken fails the appender, not the file. To carry on in a directory that earlier runs wrote to, `DirSegments::attach` lists it, seals whatever those runs left unfinished, reports anything it does not recognize without touching it, and says which number comes next.

A `Segments` can also watch what goes into each segment (`wrote`) and add attachments to it just before it is sealed (`sealing`). That is how to keep an index of your own inside every segment, where a reader finds it through the summary without decompressing a single message.

## Recovery

`recover(source)` reads a file from the front, checks every chunk, and reports how much is whole, with a summary rebuilt from the records themselves. A torn tail is cut at the last whole chunk. A damaged chunk in the middle is reported as a gap and left in place, and the chunks after it remain readable. From the result you can read the file (`IndexedReader::with_summary`), continue it (`Writer::resume`), or seal it in place (`recover::repair_file`).

A file that is empty, or that ends inside its magic or header, is what a writer leaves when it dies while creating the file. `repair_file` makes it a valid file with no messages. Anything else that does not begin like an MCAP file is refused and left as it is.

## Tests

```sh
cargo test                                  # everything, natively
cargo +nightly miri test --lib --test miri  # the pure-Rust paths under Miri
```

`tests/miri.rs` is a compact pass over the writer, both readers, recovery, all three compression schemes and the appender's threads, sized for an interpreter. It checks the `unsafe` inside the dependencies those paths reach and looks for data races in the appender. Miri cannot execute the reference `mcap` crate (C code) or the ring backend (system calls it does not model), so those are covered by the native tests only.

On Linux, `SAFE_MCAP_EXPECT=io_uring` (or `poll`) makes `tests/files.rs` fail unless the file backend is the one named. Docker's default seccomp profile blocks io_uring, so both paths can be exercised from one machine:

```sh
docker run --rm --security-opt seccomp=unconfined -e SAFE_MCAP_EXPECT=io_uring -v "$PWD":/src -w /src rust:slim cargo test
docker run --rm -e SAFE_MCAP_EXPECT=poll -v "$PWD":/src -w /src rust:slim cargo test --test files
```

## Checking a target device

`safe-mcap-check` is a small program to run on the machine and the storage an archive will live on. It writes into a new directory under the one it is given, checks its own results, removes what it wrote, and prints `ok` if every stage held: raw device speed, the appender under more load than it will ever see while a browser pages through it, a checksummed read-back of everything, newest-first paging, and repair of a segment cut at several offsets.

It needs nothing but Rust to cross-build, and the result is one static file. `.cargo/config.toml` defines the most compact build for a small aarch64 Linux device as one word:

```sh
rustup target add aarch64-unknown-linux-musl   # once
cargo small-aarch64                            # target/aarch64-unknown-linux-musl/small/safe-mcap-check, 690 KB
```

`cargo small-aarch64` is `cargo build --profile small --target aarch64-unknown-linux-musl --no-default-features --features lz4`, linked with the `rust-lld` that ships in the toolchain. The pieces, and what each is for:

| Setting | Effect |
|---|---|
| `--no-default-features --features lz4` | LZ4 only. No Zstandard, and no io_uring backend, which a kernel built without it cannot use: two dependency crates in place of about fifty |
| `opt-level = "s"` | Optimized for size. `"z"` came out larger here, and slower |
| `lto = "fat"`, `codegen-units = 1` | The whole program optimized as one unit, so unused code goes |
| `panic = "abort"` | No unwinding tables or landing pads |
| `strip = true` | No symbols |
| musl target | Statically linked; nothing needed on the device |

The same profile with other features, for comparison:

| Features | `safe-mcap-check`, static, aarch64 |
|---|---|
| none (uncompressed only) | 664 KB |
| `lz4` | 690 KB |
| `zstd` | 775 KB |
| `lz4`, `zstd` | 801 KB |
| all, with `io-uring` | 966 KB |

Most of the 664 KB is the Rust standard library and the check program itself; LZ4 support costs 26 KB on top. Then, on the device:

```sh
safe-mcap-check /mnt/usb --mb 64 --cold
```

It is a binary and not an example because examples also build the dev-dependencies, and the reference crate among them compiles C. Results from one device are in `INTEGRATION.md`.

## Not implemented

- `O_DIRECT` and registered buffers. Ring I/O goes through the page cache.
- Compression or decompression on more than one thread.
- A reader that spans segments. Open one reader per segment; `Live::open` picks the right index for each.
- Lookup of a message by anything other than time and topic. MCAP's indexes hold a timestamp and an offset per message, nothing else.
- Hardware CRC-32. The table-driven implementation measured about 3.6 GiB/s on the Apple silicon machine used for development; every byte written is covered by up to two CRCs, which is what limits uncompressed writing.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
