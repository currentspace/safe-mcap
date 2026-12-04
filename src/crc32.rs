//! CRC-32 (IEEE 802.3, the polynomial MCAP uses), computed sixteen bytes at a
//! time from lookup tables. No intrinsics, so no `unsafe`.

const POLY: u32 = 0xEDB8_8320;

const fn tables() -> [[u32; 256]; 16] {
    let mut t = [[0u32; 256]; 16];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = if c & 1 != 0 { POLY ^ (c >> 1) } else { c >> 1 };
            bit += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut i = 0;
    while i < 256 {
        let mut c = t[0][i];
        let mut k = 1;
        while k < 16 {
            c = t[0][(c & 0xff) as usize] ^ (c >> 8);
            t[k][i] = c;
            k += 1;
        }
        i += 1;
    }
    t
}

static T: [[u32; 256]; 16] = tables();

/// Incremental CRC-32 state.
#[derive(Clone, Debug)]
pub struct Crc32(u32);

impl Default for Crc32 {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32 {
    /// Starts a new checksum.
    pub const fn new() -> Self {
        Self(!0)
    }

    /// Feeds `data` into the checksum.
    pub fn update(&mut self, data: &[u8]) {
        let mut crc = self.0;
        let mut blocks = data.chunks_exact(16);
        for b in &mut blocks {
            let w0 = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) ^ crc;
            let w1 = u32::from_le_bytes([b[4], b[5], b[6], b[7]]);
            let w2 = u32::from_le_bytes([b[8], b[9], b[10], b[11]]);
            let w3 = u32::from_le_bytes([b[12], b[13], b[14], b[15]]);
            crc = T[15][(w0 & 0xff) as usize]
                ^ T[14][((w0 >> 8) & 0xff) as usize]
                ^ T[13][((w0 >> 16) & 0xff) as usize]
                ^ T[12][(w0 >> 24) as usize]
                ^ T[11][(w1 & 0xff) as usize]
                ^ T[10][((w1 >> 8) & 0xff) as usize]
                ^ T[9][((w1 >> 16) & 0xff) as usize]
                ^ T[8][(w1 >> 24) as usize]
                ^ T[7][(w2 & 0xff) as usize]
                ^ T[6][((w2 >> 8) & 0xff) as usize]
                ^ T[5][((w2 >> 16) & 0xff) as usize]
                ^ T[4][(w2 >> 24) as usize]
                ^ T[3][(w3 & 0xff) as usize]
                ^ T[2][((w3 >> 8) & 0xff) as usize]
                ^ T[1][((w3 >> 16) & 0xff) as usize]
                ^ T[0][(w3 >> 24) as usize];
        }
        for &byte in blocks.remainder() {
            crc = T[0][((crc ^ byte as u32) & 0xff) as usize] ^ (crc >> 8);
        }
        self.0 = crc;
    }

    /// Returns the checksum of everything fed so far.
    pub fn finalize(&self) -> u32 {
        !self.0
    }
}

/// CRC-32 of `data` in one call.
pub fn crc32(data: &[u8]) -> u32 {
    let mut c = Crc32::new();
    c.update(data);
    c.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bitwise(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &b in data {
            crc ^= b as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    POLY ^ (crc >> 1)
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn known_vectors() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(
            crc32(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
    }

    #[test]
    fn matches_bitwise_at_every_length_and_split() {
        let data: Vec<u8> = (0..200u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
            .collect();
        for len in 0..data.len() {
            let want = bitwise(&data[..len]);
            assert_eq!(crc32(&data[..len]), want, "len {len}");
            let mut c = Crc32::new();
            let split = len / 3;
            c.update(&data[..split]);
            c.update(&data[split..len]);
            assert_eq!(c.finalize(), want, "split len {len}");
        }
    }
}
