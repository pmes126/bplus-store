pub mod internal;
pub mod leaf;

pub use internal::InternalPage;
pub use leaf::LeafPage;

pub const LEAF_NODE_TAG: u8 = 1;
pub const INTERNAL_NODE_TAG: u8 = 0;

/// Byte offset of the page checksum field, the same in leaf and internal
/// headers so it can be found without knowing the node kind.
///
/// Reserved: written as 0 and not read. Pinned by compile-time assertions in
/// `leaf` and `internal`.
// Only those assertions read it, and `const _` items do not count as uses.
#[allow(dead_code)]
pub(crate) const PAGE_CHECKSUM_OFFSET: usize = 8;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum PageError {
    #[error("Slice too short: {msg}")]
    OffsetOutOfBounds { msg: String },
    #[error("PageFull: ")]
    PageFull {},
    #[error("Index out of bounds")]
    IndexOutOfBounds {},
    #[error("Error encoding value: {msg}")]
    InvalidPageSize { msg: String },
    #[error("Error converting from byte slice: {source}")]
    SliceTooShort {
        #[from]
        source: std::array::TryFromSliceError,
    },
    #[error("Corrupted page data: {msg}")]
    CorruptedData { msg: String },
    #[error("Error converting from byte slice")]
    FromBytesError { msg: String },
    #[error("IO error: {source}")]
    Io {
        #[from]
        source: std::io::Error,
    },
}

/// Lowercase hex of `bytes`, for `Debug` output.
pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Replaces `range` of a page's key block with `repl`, and returns the new
/// key-block length.
///
/// Both page types keep an array flush after the key block (child pointers
/// in an internal page, value slots in a leaf), so every key edit has to move
/// what follows `range`: the rest of the key block, then the `tail_len` bytes
/// of that array. This moves them in one overlap-safe copy, which is correct
/// whether the block grows or shrinks. Moving the array and the keys
/// separately goes wrong when the block shrinks: the array lands on keys not
/// yet moved. The caller has checked that the result fits in `buf`.
pub(crate) fn splice_key_block(
    buf: &mut [u8],
    keys_start: usize,
    block_len: usize,
    tail_len: usize,
    range: std::ops::Range<usize>,
    repl: &[u8],
) -> usize {
    debug_assert!(range.start <= range.end && range.end <= block_len);
    let src = keys_start + range.end..keys_start + block_len + tail_len;
    let dst = keys_start + range.start + repl.len();
    debug_assert!(dst + src.len() <= buf.len(), "splice does not fit");
    buf.copy_within(src, dst);
    buf[keys_start + range.start..dst].copy_from_slice(repl);
    block_len - range.len() + repl.len()
}

#[cfg(test)]
mod tests {
    use super::splice_key_block;

    /// A buffer of `keys` then `tail` then filler, spliced, must read as the
    /// edited keys then the unchanged tail.
    fn check(keys: &[u8], tail: &[u8], range: std::ops::Range<usize>, repl: &[u8]) {
        let start = 3; // as if after a header
        let mut buf = vec![0xEEu8; 64];
        buf[start..start + keys.len()].copy_from_slice(keys);
        buf[start + keys.len()..start + keys.len() + tail.len()].copy_from_slice(tail);
        let new_len =
            splice_key_block(&mut buf, start, keys.len(), tail.len(), range.clone(), repl);

        let mut want = keys.to_vec();
        want.splice(range, repl.iter().copied());
        assert_eq!(new_len, want.len());
        assert_eq!(&buf[start..start + new_len], &want[..]);
        assert_eq!(&buf[start + new_len..start + new_len + tail.len()], tail);
        assert!(buf[..start].iter().all(|&b| b == 0xEE), "header untouched");
    }

    #[test]
    fn splice_grows_shrinks_and_keeps_the_tail() {
        let keys = b"aaaaBBBBcccc";
        let tail = b"0123456789";
        for range in [0..0, 0..4, 4..8, 8..12, 12..12, 0..12] {
            for repl in [&b""[..], b"x", b"yyyy", b"zzzzzzzzz"] {
                check(keys, tail, range.clone(), repl);
            }
        }
        // Empty key block, and no tail.
        check(b"", tail, 0..0, b"new");
        check(keys, b"", 4..8, b"q");
    }
}
