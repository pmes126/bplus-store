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
