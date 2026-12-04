//! Chunk compression, implemented entirely in Rust.

#[cfg(any(feature = "lz4", feature = "zstd"))]
use std::io::Read;

use crate::{McapError, Result};

/// How the records inside a chunk are compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// Store records as they are.
    None,
    /// LZ4 frame format: fast in both directions, modest ratio.
    #[cfg(feature = "lz4")]
    Lz4,
    /// Zstandard: better ratio, slower to write.
    #[cfg(feature = "zstd")]
    Zstd,
}

impl Compression {
    /// The name stored in chunk records.
    pub fn name(self) -> &'static str {
        match self {
            Self::None => "",
            #[cfg(feature = "lz4")]
            Self::Lz4 => "lz4",
            #[cfg(feature = "zstd")]
            Self::Zstd => "zstd",
        }
    }

    /// Appends the compressed form of `input` to `out`.
    pub(crate) fn compress(self, input: &[u8], out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::None => out.extend_from_slice(input),
            #[cfg(feature = "lz4")]
            Self::Lz4 => {
                use std::io::Write;
                let mut enc = lz4_flex::frame::FrameEncoder::new(&mut *out);
                enc.write_all(input)?;
                enc.finish().map_err(|e| McapError::Io(e.into()))?;
            }
            #[cfg(feature = "zstd")]
            Self::Zstd => {
                ruzstd::encoding::compress(
                    input,
                    &mut *out,
                    ruzstd::encoding::CompressionLevel::Fastest,
                );
            }
        }
        Ok(())
    }
}

/// Replaces the contents of `out` with the decompressed form of `input`,
/// which must expand to exactly `size` bytes.
pub(crate) fn decompress(name: &str, input: &[u8], size: u64, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    let size = usize::try_from(size).map_err(|_| McapError::TooLarge("chunk"))?;
    match name {
        "" => {
            if input.len() != size {
                return Err(McapError::Decompression(format!(
                    "uncompressed chunk holds {} bytes but declares {size}",
                    input.len()
                )));
            }
            out.extend_from_slice(input);
            Ok(())
        }
        #[cfg(feature = "lz4")]
        "lz4" => expand(lz4_flex::frame::FrameDecoder::new(input), size, out),
        #[cfg(feature = "zstd")]
        "zstd" => {
            let dec = ruzstd::decoding::StreamingDecoder::new(input)
                .map_err(|e| McapError::Decompression(e.to_string()))?;
            expand(dec, size, out)
        }
        other => Err(McapError::UnsupportedCompression(other.to_owned())),
    }
}

/// The declared size comes from the file, so it bounds how much is read but
/// is not trusted for more than this much allocation up front.
#[cfg(any(feature = "lz4", feature = "zstd"))]
const MAX_PREALLOC: usize = 256 << 20;

#[cfg(any(feature = "lz4", feature = "zstd"))]
fn expand(dec: impl Read, size: usize, out: &mut Vec<u8>) -> Result<()> {
    out.try_reserve_exact(size.min(MAX_PREALLOC))
        .map_err(|_| McapError::TooLarge("chunk"))?;
    let got = dec
        .take(size as u64 + 1)
        .read_to_end(out)
        .map_err(|e| McapError::Decompression(e.to_string()))?;
    if got != size {
        return Err(McapError::Decompression(format!(
            "chunk declares {size} bytes but expands to {}{got}",
            if got > size { "at least " } else { "" }
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all() -> Vec<Compression> {
        vec![
            Compression::None,
            #[cfg(feature = "lz4")]
            Compression::Lz4,
            #[cfg(feature = "zstd")]
            Compression::Zstd,
        ]
    }

    #[test]
    fn every_scheme_restores_its_input() {
        let mut input = Vec::new();
        // An interpreter such as Miri needs a much smaller input.
        let words = if cfg!(miri) { 1_500 } else { 50_000u32 };
        for i in 0..words {
            input.extend_from_slice(&(i / 7).to_le_bytes());
        }
        for c in all() {
            for sample in [&input[..], &input[..1], &[]] {
                let mut packed = b"prefix".to_vec();
                c.compress(sample, &mut packed).unwrap();
                let mut out = vec![0xAA; 3];
                decompress(c.name(), &packed[6..], sample.len() as u64, &mut out).unwrap();
                assert_eq!(out, sample, "{c:?}");
            }
        }
    }

    #[test]
    fn wrong_declared_size_is_rejected() {
        let input = vec![7u8; 4096];
        for c in all() {
            let mut packed = Vec::new();
            c.compress(&input, &mut packed).unwrap();
            let mut out = Vec::new();
            for wrong in [0, 4095, 4097, 1 << 40] {
                assert!(
                    matches!(
                        decompress(c.name(), &packed, wrong, &mut out),
                        Err(McapError::Decompression(_))
                    ),
                    "{c:?} with declared size {wrong}"
                );
            }
        }
    }

    #[test]
    fn unknown_scheme_is_rejected() {
        let mut out = Vec::new();
        assert!(matches!(
            decompress("brotli", &[], 0, &mut out),
            Err(McapError::UnsupportedCompression(_))
        ));
    }
}
