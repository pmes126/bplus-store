pub mod raw;

use smallvec::SmallVec;

/// Inline capacity for scratch buffers used during key decoding and search.
/// 256 bytes covers virtually all practical key sizes without heap allocation.
pub const SCRATCH_CAP: usize = 256;

/// Stack-allocated scratch buffer for key operations. Spills to heap only if a
/// key exceeds [`SCRATCH_CAP`] bytes.
pub type ScratchBuf = SmallVec<[u8; SCRATCH_CAP]>;

pub trait KeyBlockFormat: Send + Sync + 'static {
    /// Stable on-disk id; store this in the page header.
    fn format_id(&self) -> u8;

    /// Binary search in the key block: `Ok(idx)` if found, else `Err(insertion idx)`.
    fn seek(&self, block: &[u8], needle: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize>;
    /// Returns the i-th key's encoded bytes (formats that compress keys decode
    /// into `scratch`).
    fn decode_at<'s>(&self, blk: &'s [u8], i: usize, _scratch: &mut ScratchBuf) -> &'s [u8];
    /// Decodes the length of an entry and returns the Range of bytes for the entry.
    fn entry_range(&self, block: &[u8], idx: usize) -> std::ops::Range<usize>;
    /// Count the number of entries in the block.
    fn count(&self, p: &[u8]) -> usize;
    /// Encodes a sorted list of keys as a whole block.
    fn encode_all(&self, keys: &[&[u8]], out: &mut Vec<u8>);
    /// PLAN: return the byte range in the `block` to replace, this is occupied by the previous
    /// value and the exact bytes to insert there.
    /// `delta = insert_bytes.len() as isize - (range.end - range.start) as isize`
    fn insert_plan(
        &self,
        block: &[u8],
        idx: usize,
        new_key: &[u8],
        scratch: &mut ScratchBuf,
    ) -> (std::ops::Range<usize>, Vec<u8>);
    /// PLAN: return the byte range in the `block` to remove, and the exact bytes to insert there.
    fn delete_plan(
        &self,
        block: &[u8],
        idx: usize,
        scratch: &mut ScratchBuf,
    ) -> (std::ops::Range<usize>, Vec<u8>);
    /// PLAN: return the byte range in the `block` to replace, and the exact bytes to insert there.
    fn replace_plan(
        &self,
        block: &[u8],
        idx: usize,
        new_key: &[u8],
        scratch: &mut ScratchBuf,
    ) -> (std::ops::Range<usize>, Vec<u8>);
    /// Split the key block at logical entry `idx`, writing valid left/right blocks.
    /// Implementations must avoid full re-encode:
    /// - Raw: just slice at the entry boundary.
    /// - Raw+Restarts: slice + keep only restart offsets on each side, shifting them relative to side.
    fn split_into(&self, block: &[u8], idx: usize, left_out: &mut Vec<u8>, right_out: &mut Vec<u8>);
    /// Whether `block` holds exactly `count` well-formed keys and nothing
    /// else; checked on every page read from disk, so later reads can index
    /// the block without bounds surprises.
    fn validate(&self, block: &[u8], count: usize) -> bool;
}

/// Runtime-configurable enum (handy for `TreeConfig`);
#[repr(u8)]
#[derive(Debug, Clone, Copy)]
pub enum KeyFormat {
    Raw(raw::RawFormat) = 0,
    // 1 = PrefixRestarts (unimplemented)
}

impl KeyFormat {
    pub fn as_dyn(&self) -> &dyn KeyBlockFormat {
        match self {
            Self::Raw(f) => f,
        }
    }
    pub fn id(self) -> u8 {
        self.as_dyn().format_id()
    }
    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            0 => Some(Self::Raw(raw::RawFormat)),
            // 1 => PrefixRestarts (unimplemented)
            _ => None,
        }
    }
}

/// Static singletons → used by pages to resolve `key_format_id`
pub static RAW_FORMAT: raw::RawFormat = raw::RawFormat;

/// Simple resolver used by pages (leaf/internal) to map header `key_format_id` to a format.
pub fn resolve_key_format(id: u8) -> Option<&'static dyn KeyBlockFormat> {
    match id {
        0 => Some(&RAW_FORMAT),
        // 1 => PrefixRestarts (unimplemented)
        _ => None,
    }
}
