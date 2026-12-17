//! On-disk record format (see DISK-RECORD-FORMAT.md). All integers are
//! little-endian; records are packed back to back with no alignment.
//!
//! ```text
//! 0   u32  magic "TPR1"
//! 4   u8   format version (1)
//! 5   u8   flags (0)
//! 6   u16  key length k
//! 8   u32  value length v
//! 12  u64  logical version
//! 20  [k]  key
//! .   [v]  value
//! .   u32  CRC32C of every byte above
//! ```

use crate::Error;

pub const MAGIC: u32 = u32::from_le_bytes(*b"TPR1");
pub const FORMAT: u8 = 1;
pub const HEADER: usize = 20;
pub const TRAILER: usize = 4;

pub fn record_len(key_len: usize, value_len: usize) -> usize {
    HEADER + key_len + value_len + TRAILER
}

pub fn encode(buf: &mut Vec<u8>, key: &[u8], ver: u64, value: &[u8]) {
    buf.clear();
    buf.extend_from_slice(&MAGIC.to_le_bytes());
    buf.push(FORMAT);
    buf.push(0);
    buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(&ver.to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
    let crc = crc32c(buf);
    buf.extend_from_slice(&crc.to_le_bytes());
}

pub struct Record<'a> {
    pub key: &'a [u8],
    pub ver: u64,
    pub value: &'a [u8],
}

/// Parses and checks one whole record: header, lengths against the bytes
/// actually read, and the checksum. Any mismatch is `Corrupt`.
pub fn parse(rec: &[u8]) -> Result<Record<'_>, Error> {
    if rec.len() < HEADER + TRAILER {
        return Err(Error::Corrupt);
    }
    let u16_at = |i: usize| u16::from_le_bytes(rec[i..i + 2].try_into().unwrap()) as usize;
    let u32_at = |i: usize| u32::from_le_bytes(rec[i..i + 4].try_into().unwrap());
    if u32_at(0) != MAGIC || rec[4] != FORMAT || rec[5] != 0 {
        return Err(Error::Corrupt);
    }
    let (klen, vlen) = (u16_at(6), u32_at(8) as usize);
    if record_len(klen, vlen) != rec.len() {
        return Err(Error::Corrupt);
    }
    let body = rec.len() - TRAILER;
    if !cfg!(feature = "mut_skip_checksum") && crc32c(&rec[..body]) != u32_at(body) {
        return Err(Error::Corrupt);
    }
    Ok(Record {
        key: &rec[HEADER..HEADER + klen],
        ver: u64::from_le_bytes(rec[12..20].try_into().unwrap()),
        value: &rec[HEADER + klen..body],
    })
}

/// The value, if `rec` is exactly the record for (`key`, `ver`).
pub fn decode<'a>(rec: &'a [u8], key: &[u8], ver: u64) -> Result<&'a [u8], Error> {
    let r = parse(rec)?;
    if r.key != key || r.ver != ver {
        return Err(Error::Corrupt);
    }
    Ok(r.value)
}

const CRC_TABLE: [u32; 256] = crc_table();

const fn crc_table() -> [u32; 256] {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { (c >> 1) ^ 0x82F6_3B78 } else { c >> 1 };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
}

/// CRC32C (Castagnoli), one byte at a time.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c = CRC_TABLE[((c ^ b as u32) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn round_trip_and_every_single_bit_flip_is_caught() {
        let mut buf = Vec::new();
        encode(&mut buf, b"key", 42, b"value bytes");
        assert_eq!(buf.len(), record_len(3, 11));
        assert_eq!(decode(&buf, b"key", 42).unwrap(), b"value bytes");
        assert_eq!(decode(&buf, b"key", 43).unwrap_err(), Error::Corrupt);
        assert_eq!(decode(&buf, b"kez", 42).unwrap_err(), Error::Corrupt);
        assert_eq!(decode(&buf[..buf.len() - 1], b"key", 42).unwrap_err(), Error::Corrupt);
        for bit in 0..buf.len() * 8 {
            let mut bad = buf.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(decode(&bad, b"key", 42).is_err(), "bit {bit} flipped unnoticed");
        }
    }
}
