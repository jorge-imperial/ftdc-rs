//! Unsigned LEB128 integers, as stored in an FTDC delta block.
//!
//! Each byte contributes its low 7 bits. The high bit is set when another
//! byte follows. Ten payload bytes fill a `u64` (9 × 7 + 1). One more byte
//! would shift by 70, which is not a value this encoding can represent.
//!
//! A zero byte is a zero value. In the delta block that zero is also the
//! start of a run of zeros; the run length itself is the next integer and
//! is decoded by the chunk reader. Reaching the end of the buffer while a
//! value is still open means the chunk is truncated.

use crate::errors::FileDecoderError;

/// A read position in a delta block.
///
/// The block is the tail of the inflated chunk, after the reference
/// document and the two header words. The cursor borrows that tail. An
/// owned copy used to be taken here and then thrown away with the chunk.
pub(crate) struct RangeCursor<'a> {
    buffer: &'a [u8],
    at: usize,
}

impl<'a> RangeCursor<'a> {
    pub(crate) fn new(buffer: &'a [u8]) -> Self {
        Self { buffer, at: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buffer.len().saturating_sub(self.at)
    }
}

/// Read one unsigned LEB128 integer.
///
/// A zero is a real value (it starts a run of zeros). Running off the end
/// of the buffer used to return 0 as well, so a short chunk was decoded as
/// a run of quiet zeros instead of a broken file.
pub(crate) fn unpack(data_range_cursor: &mut RangeCursor) -> Result<u64, FileDecoderError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;

    loop {
        if data_range_cursor.at >= data_range_cursor.buffer.len() {
            return Err(FileDecoderError::varint(format!(
                "FTDC varint ran past the end of the delta block"
            )));
        }
        // A u64 has room for 10 payload bytes (9 * 7 + 1). One more byte
        // would shift by 70 and panic, and it cannot be a legal value.
        if shift >= 64 {
            return Err(FileDecoderError::varint(format!(
                "FTDC varint is wider than 64 bits"
            )));
        }
        let b = data_range_cursor.buffer[data_range_cursor.at];
        data_range_cursor.at += 1;

        result |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

#[cfg(test)]
mod tests {
    use super::{RangeCursor, unpack};
    use crate::errors::FileDecoderError;

    fn encode(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let mut byte = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if n == 0 {
                return out;
            }
        }
    }

    #[test]
    fn single_byte_values() {
        for value in [0u64, 1, 0x3f, 0x7f] {
            let bytes = [value as u8];
            let mut cursor = RangeCursor::new(&bytes);
            assert_eq!(unpack(&mut cursor).unwrap(), value);
            assert_eq!(cursor.remaining(), 0);
        }
    }

    #[test]
    fn multi_byte_values_round_trip() {
        for value in [
            0x80u64,
            300,
            16_383,
            16_384,
            u32::MAX as u64,
            1 << 56,
            i64::MAX as u64,
            u64::MAX - 1,
            u64::MAX,
        ] {
            let bytes = encode(value);
            let mut cursor = RangeCursor::new(&bytes);
            assert_eq!(unpack(&mut cursor).unwrap(), value, "{value}");
            assert_eq!(cursor.remaining(), 0, "{value}");
        }
        // u64::MAX needs exactly the ten bytes the format allows.
        assert_eq!(encode(u64::MAX).len(), 10);
    }

    #[test]
    fn known_encoding_of_300() {
        let bytes = [0xac, 0x02];
        let mut cursor = RangeCursor::new(&bytes);
        assert_eq!(unpack(&mut cursor).unwrap(), 300);
    }

    #[test]
    fn consecutive_values_advance_the_cursor() {
        let mut bytes = encode(5);
        bytes.extend(encode(1_000_000));
        bytes.extend(encode(0));
        let mut cursor = RangeCursor::new(&bytes);
        assert_eq!(unpack(&mut cursor).unwrap(), 5);
        assert_eq!(unpack(&mut cursor).unwrap(), 1_000_000);
        assert_eq!(cursor.remaining(), 1);
        assert_eq!(unpack(&mut cursor).unwrap(), 0);
        assert_eq!(cursor.remaining(), 0);
    }

    #[test]
    fn empty_buffer_is_an_error() {
        let mut cursor = RangeCursor::new(&[]);
        assert!(matches!(
            unpack(&mut cursor),
            Err(FileDecoderError::Varint(_))
        ));
    }

    #[test]
    fn open_continuation_at_end_is_an_error() {
        let bytes = [0x80, 0x80];
        let mut cursor = RangeCursor::new(&bytes);
        let err = unpack(&mut cursor).unwrap_err();
        assert!(matches!(err, FileDecoderError::Varint(_)));
        assert!(err.to_string().contains("end"), "{err}");
    }

    #[test]
    fn eleventh_byte_is_rejected() {
        // Ten continuation bytes, then a terminator. Shift would be 70.
        let mut bytes = vec![0xffu8; 10];
        bytes.push(0x01);
        let mut cursor = RangeCursor::new(&bytes);
        let err = unpack(&mut cursor).unwrap_err();
        assert!(matches!(err, FileDecoderError::Varint(_)));
        assert!(err.to_string().contains("64 bits"), "{err}");
    }

    #[test]
    fn remaining_counts_unread_bytes() {
        let bytes = [0x01, 0x02, 0x03];
        let mut cursor = RangeCursor::new(&bytes);
        assert_eq!(cursor.remaining(), 3);
        unpack(&mut cursor).unwrap();
        assert_eq!(cursor.remaining(), 2);
    }
}
