// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` CRC-64/XZ (ECMA-182 reflected) framing checksum.
//!
//! This checksum detects accidental corruption of shared-memory frame bytes.
//! It provides no cryptographic authentication or confidentiality.

/// Reflected ECMA-182 polynomial used by CRC-64/XZ.
const POLY_REFLECTED: u64 = 0xC96C_5795_D787_0F42;

/// Initial register state and final XOR mask for CRC-64/XZ.
const INIT_XOROUT: u64 = u64::MAX;

/// Incremental CRC-64/XZ hasher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crc64Xz {
    state: u64,
}

impl Default for Crc64Xz {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc64Xz {
    /// Creates a new CRC-64/XZ hasher initialized to the standard seed.
    #[must_use]
    pub const fn new() -> Self {
        Self { state: INIT_XOROUT }
    }

    /// Feeds a byte slice into the running CRC-64/XZ state.
    pub fn update(&mut self, data: &[u8]) {
        for &byte in data {
            self.state ^= u64::from(byte);
            let mut bit = 0u8;
            while bit < 8 {
                let lsb = self.state & 1;
                self.state >>= 1;
                if lsb != 0 {
                    self.state ^= POLY_REFLECTED;
                }
                bit += 1;
            }
        }
    }

    /// Finalizes and returns the CRC-64/XZ digest.
    #[must_use]
    pub const fn finalize(self) -> u64 {
        self.state ^ INIT_XOROUT
    }
}

/// Computes the CRC-64/XZ digest over a single byte slice.
#[must_use]
pub fn crc64_xz(data: &[u8]) -> u64 {
    let mut hasher = Crc64Xz::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc64_xz_matches_standard_check_vector() {
        // Canonical CRC-64/XZ check value for ASCII "123456789".
        assert_eq!(crc64_xz(b"123456789"), 0x995D_C9BB_DF19_39FA);
    }

    #[test]
    fn crc64_xz_incremental_matches_contiguous() {
        let mut hasher = Crc64Xz::new();
        hasher.update(b"1234");
        hasher.update(b"56789");
        assert_eq!(hasher.finalize(), crc64_xz(b"123456789"));
    }

    #[test]
    fn crc64_xz_detects_single_bit_flip() {
        let mut buf = *b"uProtocol SHM frame integrity check";
        let clean = crc64_xz(&buf);
        buf[12] ^= 0x01;
        let flipped = crc64_xz(&buf);
        assert_ne!(clean, flipped);
    }
}
