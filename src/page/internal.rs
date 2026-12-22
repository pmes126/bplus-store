//! `page::internal` — slotted internal page with pluggable key-block format.
//!
//! Layout (in a `PAGE_SIZE` buffer):
//! [ header ][ KEY BLOCK ][ CHILDREN ARRAY ][ free ... ]

// Offsets and lengths are stored as u16: every value is bounded by the
// 4 KB page (PAGE_SIZE is pinned by a compile-time assertion).
#![allow(clippy::cast_possible_truncation)]
//             ^ keys_end      ^ children_end
//!             `keys_end` = HEADER + `key_block_len`
//!             `children_end` = `keys_end` + (`key_count` + 1) * `CHILD_ID_SIZE`
//!
//! Invariants:
//! - `keys_end` <= `children_start`
//! - `children_end` <= `BUFFER_SIZE` (offsets are relative to the buffer after the header)
//! - `key_count` == number of slots

use crate::bplustree::node::NodeId;
use crate::keyfmt::KeyBlockFormat; // use the trait and resolve by id
use crate::keyfmt::KeyFormat; // use the trait and resolve by id
use crate::keyfmt::ScratchBuf;
use crate::keyfmt::raw;
use crate::keyfmt::resolve_key_format; // you implement: u8 -> &'static dyn KeyBlockFormat
use crate::layout::PAGE_SIZE;
use crate::page::INTERNAL_NODE_TAG;
use crate::page::PageError;
use zerocopy::{AsBytes, FromBytes, FromZeroes};

use std::convert::TryInto;
use std::fmt;
use std::fmt::Debug;

#[inline]
fn read_u64_le(buf: &[u8]) -> u64 {
    u64::from_le_bytes(buf.try_into().unwrap()) // <-- read only the 8 bytes at `off`
}

#[inline]
fn write_u64_le(buf: &mut [u8], off: usize, v: u64) {
    let b = v.to_le_bytes();
    buf[off..off + std::mem::size_of::<u64>()].copy_from_slice(&b); // <-- write only the 8 bytes at `off`
}

#[repr(C)]
#[derive(Clone, Copy, AsBytes, FromZeroes, FromBytes, Debug)]
pub struct Header {
    kind: u8,
    keyfmt_id: u8,
    key_count: u16,
    key_block_len: u16,
    /// Keeps `checksum` at the same offset as in the leaf header.
    reserved: u16,
    /// Reserved: written as 0 and not read.
    checksum: u32,
}

pub(crate) const CHILD_ID_SIZE: usize = core::mem::size_of::<NodeId>();

/// Whether a key block ending at `keys_end` followed by `children` child
/// pointers fits in the page buffer (offsets are relative to `buf`, which
/// excludes the header).
#[inline]
const fn fits(keys_end: usize, children: usize) -> bool {
    keys_end + children * CHILD_ID_SIZE <= BUFFER_SIZE
}
pub(crate) const HEADER_SIZE: usize = std::mem::size_of::<Header>();
pub(crate) const BUFFER_SIZE: usize = PAGE_SIZE - HEADER_SIZE;
/// Offset of the key block in `buf` (which starts after the header).
const KEYS_START: usize = 0;
const _: () = assert!(std::mem::offset_of!(Header, checksum) == crate::page::PAGE_CHECKSUM_OFFSET);
const _: () = assert!(HEADER_SIZE == 12);

// Borrowed/mutable view over a leaf page buffer.
#[repr(C)]
#[derive(Clone, Copy, AsBytes, FromZeroes, FromBytes)]
pub struct InternalPage {
    header: Header,
    buf: [u8; BUFFER_SIZE],
}

impl InternalPage {
    pub fn new(keyfmt_id: KeyFormat) -> Self {
        Self {
            header: Header {
                kind: INTERNAL_NODE_TAG,
                keyfmt_id: keyfmt_id.id(),
                key_count: 0u16,
                key_block_len: 0u16,
                reserved: 0,
                checksum: 0,
            },
            buf: [0u8; BUFFER_SIZE],
        }
    }

    #[inline]
    pub fn from_bytes(buf: &[u8; PAGE_SIZE]) -> Result<&Self, PageError> {
        Self::ref_from(buf).ok_or_else(|| PageError::FromBytesError {
            msg: "Failed to convert bytes to InternalPage".to_string(),
        })
    }

    /// Checks that the header describes a well-formed page: a known key
    /// format, and a key block of exactly `key_count` keys followed by
    /// `key_count + 1` child pointers, all inside the page. Run on every page
    /// read from disk; a page this code wrote always passes.
    ///
    /// # Errors
    ///
    /// [`PageError::CorruptedData`] naming the first check that fails.
    pub fn validate(&self) -> Result<(), PageError> {
        let bad = |msg: String| Err(PageError::CorruptedData { msg });
        let Some(fmt) = KeyFormat::from_id(self.keyfmt_id()) else {
            return bad(format!("unknown key format id {}", self.keyfmt_id()));
        };
        let count = self.key_count() as usize;
        if !fits(self.keys_end(), count + 1) {
            return bad(format!(
                "internal layout: {count} keys in {} bytes and their children overflow the page",
                self.keys_end()
            ));
        }
        if !fmt.as_dyn().validate(&self.buf[..self.keys_end()], count) {
            return bad(format!("internal key block does not hold {count} keys"));
        }
        Ok(())
    }

    #[inline]
    #[allow(clippy::wrong_self_convention)]
    pub fn to_bytes(&self) -> Result<&[u8; PAGE_SIZE], std::array::TryFromSliceError> {
        let array: &[u8; PAGE_SIZE] = self.as_bytes().try_into()?;
        Ok(array)
    }

    // --- header accessors ---

    #[inline]
    pub const fn key_count(&self) -> u16 {
        self.header.key_count
    }

    #[inline]
    pub const fn keyfmt_id(&self) -> u8 {
        self.header.keyfmt_id
    }

    #[inline]
    const fn set_key_count(&mut self, n: u16) {
        self.header.key_count = n;
    }

    #[inline]
    const fn key_block_len(&self) -> u16 {
        self.header.key_block_len
    }

    #[inline]
    const fn set_key_block_len(&mut self, n: u16) {
        self.header.key_block_len = n;
    }

    #[inline]
    const fn keys_end(&self) -> usize {
        self.key_block_len() as usize
    }

    #[inline]
    const fn children_base(&self) -> usize {
        self.keys_end()
    }

    #[inline]
    const fn children_len(&self) -> usize {
        (self.key_count() as usize + 1) * CHILD_ID_SIZE
    }

    #[inline]
    const fn children_end(&self) -> usize {
        self.children_base() + self.children_len()
    }

    /// Returns the number of bytes consumed by keys and child pointers (excludes header).
    pub const fn used_bytes(&self) -> usize {
        self.key_block_len() as usize + self.children_len()
    }

    // --- derived regions ---

    #[inline]
    fn key_block(&self) -> &[u8] {
        &self.buf[KEYS_START..self.keys_end()]
    }

    // Resolve runtime key format
    pub fn key_fmt(&self) -> &dyn KeyBlockFormat {
        resolve_key_format(self.keyfmt_id())
            .expect("unknown key format id; register it in keyfmt::resolve_key_format")
    }

    // Return the keyfmt_id of this page's header as a u8, for use in the manifest and page header.

    // Lightweight view for calling the format
    fn key_run(&self) -> PageKeyRun<'_> {
        PageKeyRun {
            body: self.key_block(),
            fmt: self.key_fmt(),
        }
    }

    // ---- search ----
    /// Lower bound on encoded key bytes; returns insertion index.
    pub fn lower_bound(&self, key_enc: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.key_run().seek(key_enc, scratch)
    }

    /// Find slot for encoded key bytes; returns Result(idx existing, idx insertion).
    #[cfg(test)]
    pub fn find_slot(&self, key_enc: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.key_run().seek(key_enc, scratch)
    }

    // -------- slot access --------
    // -------- insert (encoded key & child) --------
    /// Insert a separator key at index `idx` (`0..=key_count`), shifting existing keys/children to
    /// the right. The new child pointer is written at `idx+1`.
    pub fn insert_separator(
        &mut self,
        idx: usize,
        key: &[u8],
        right_child: u64,
    ) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx > count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .insert_plan(self.key_block(), idx, key, &mut ScratchBuf::new());
        // One more key and one more child.
        if !fits(self.keys_end() - range.len() + repl.len(), count + 2) {
            return Err(PageError::PageFull {});
        }
        self.splice_keys(range, &repl, self.children_len());
        // key_count is not yet incremented: count + 1 children are stored.
        self.children_shift_right_from(idx + 1, count + 1);
        self.write_child_at(idx + 1, right_child)?;
        self.set_key_count(count as u16 + 1);
        Ok(())
    }

    /// Insert a new key at index `idx` (`0..=key_count`), shifting existing keys to the right.
    pub fn insert_key_at(&mut self, idx: usize, key: &[u8]) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx > count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .insert_plan(self.key_block(), idx, key, &mut ScratchBuf::new());
        // Room for the child the caller adds next (see `push_front`).
        if !fits(self.keys_end() - range.len() + repl.len(), count + 2) {
            return Err(PageError::PageFull {});
        }
        self.splice_keys(range, &repl, self.children_len());
        self.set_key_count(count as u16 + 1);
        Ok(())
    }

    /// Append a separator key and its right child at the far right.
    /// `sep_key_enc` is the encoded key bytes (already order-preserving).
    pub fn append(&mut self, sep_key_enc: &[u8], right_child: u64) -> Result<(), PageError> {
        let idx = self.key_count() as usize; // append at end
        self.insert_separator(idx, sep_key_enc, right_child)?;
        Ok(())
    }

    /// Splits this page as if separator `key`, with right child `right_child`,
    /// had been inserted at `pos`; for a page too full to take it. Returns the
    /// left half, the right half and the key promoted between them. `self` is
    /// unchanged.
    ///
    /// The promoted key is chosen by bytes, not by count: with keys of mixed
    /// lengths a count split can leave one half too full for the new key.
    /// Weighing each key with its right child, the promoted key is the first
    /// whose end reaches half the total, so each half holds at most half the
    /// total plus one child pointer. Keys are at most `MAX_KEY_LEN`, so the
    /// total is at most a page plus one entry and each half fits.
    pub fn split_with_separator(
        &self,
        pos: usize,
        key: &[u8],
        right_child: u64,
    ) -> Result<(Self, Self, Vec<u8>), PageError> {
        let count = self.key_count() as usize;
        if pos > count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let mut scratch = ScratchBuf::new();
        let mut keys = (0..count)
            .map(|i| self.get_key_at(i, &mut scratch).map(<[u8]>::to_vec))
            .collect::<Result<Vec<_>, _>>()?;
        let mut children = (0..=count)
            .map(|i| self.read_child_at(i))
            .collect::<Result<Vec<_>, _>>()?;
        keys.insert(pos, key.to_vec());
        children.insert(pos + 1, right_child);

        // Each half keeps at least one key, and one is promoted.
        let n = keys.len();
        if n < 3 {
            return Err(PageError::PageFull {});
        }
        let fmt = self.key_fmt();
        let weight = |k: &Vec<u8>| {
            let mut enc = Vec::new();
            fmt.encode_all(&[k.as_slice()], &mut enc);
            enc.len() + CHILD_ID_SIZE
        };
        let weights: Vec<usize> = keys.iter().map(weight).collect();
        let half = weights.iter().sum::<usize>().div_ceil(2);
        let mut mid = 0;
        let mut before = 0;
        while mid < n - 1 && before + weights[mid] < half {
            before += weights[mid];
            mid += 1;
        }
        let mid = mid.clamp(1, n - 2);

        let keyfmt =
            KeyFormat::from_id(self.keyfmt_id()).ok_or_else(|| PageError::CorruptedData {
                msg: format!("unknown key format id {}", self.keyfmt_id()),
            })?;
        // A half: its leftmost child, then each key with its right child.
        let build = |keys_range: std::ops::Range<usize>| -> Result<Self, PageError> {
            let mut page = Self::new(keyfmt);
            page.write_leftmost_child(children[keys_range.start])?;
            for i in keys_range {
                page.append(&keys[i], children[i + 1])?;
            }
            Ok(page)
        };
        let left = build(0..mid)?;
        let right = build(mid + 1..n)?;
        Ok((left, right, keys.swap_remove(mid)))
    }

    /// Push front a separator key and it's *left* child at idx 0. Used by borrowing ops.
    pub fn push_front(&mut self, sep_key_enc: &[u8], left_child: u64) -> Result<(), PageError> {
        self.insert_key_at(0, sep_key_enc)?;
        // insert_key_at counted the new key but added no child (it reserved
        // room for one): key_count children are stored.
        self.children_shift_right_from(0, self.key_count() as usize);
        self.write_child_at(0, left_child)?;
        Ok(())
    }

    /// Delete the separator at index `idx` (and child at `idx+1`)
    pub fn delete_separator(&mut self, idx: usize) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .delete_plan(self.key_block(), idx, &mut ScratchBuf::new());
        // Drop child idx + 1, leaving `count` children to move with the keys.
        self.children_shift_left_from(idx + 1, count + 1);
        self.splice_keys(range, &repl, count * CHILD_ID_SIZE);
        self.set_key_count(count as u16 - 1);
        Ok(())
    }

    /// overwrite key at index `idx` with new key bytes
    pub fn replace_key_at(&mut self, idx: usize, key_bytes: &[u8]) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .replace_plan(self.key_block(), idx, key_bytes, &mut ScratchBuf::new());
        // Same key and child counts.
        if !fits(self.keys_end() - range.len() + repl.len(), count + 1) {
            return Err(PageError::PageFull {});
        }
        self.splice_keys(range, &repl, self.children_len());
        Ok(())
    }

    pub fn delete_key_at(
        &mut self,
        idx: usize,
        scratch: &mut ScratchBuf,
    ) -> Result<Vec<u8>, PageError> {
        let count = self.key_count() as usize;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let key = self
            .key_fmt()
            .decode_at(self.key_block(), idx, scratch)
            .to_vec();
        let (range, repl) = self.key_fmt().delete_plan(self.key_block(), idx, scratch);
        // Every child stays (see `delete_child_at`).
        self.splice_keys(range, &repl, self.children_len());
        self.set_key_count(count as u16 - 1);
        Ok(key)
    }

    /// Splices the key block (see [`crate::page::splice_key_block`]), moving
    /// the first `tail_len` bytes of the child array with it, and records the
    /// new length.
    fn splice_keys(&mut self, range: std::ops::Range<usize>, repl: &[u8], tail_len: usize) {
        let (start, len) = (KEYS_START, self.key_block_len() as usize);
        let new_len =
            crate::page::splice_key_block(&mut self.buf, start, len, tail_len, range, repl);
        self.set_key_block_len(new_len as u16);
    }

    /// Deletes the key at index `key_count() -1 `  without changing the child - used as a part of
    /// a split to fix the left page invariants.
    pub fn pop_last_key(&mut self, scratch: &mut ScratchBuf) -> Result<Vec<u8>, PageError> {
        let idx = self.key_count() as usize - 1;
        self.delete_key_at(idx, scratch)
    }

    /// Insert a new separator key (encoded bytes) and child pointer, finding the correct slot.
    #[cfg(test)]
    pub fn insert_encoded(&mut self, key: &[u8], child: u64) -> Result<(), PageError> {
        // Found or not, insert at the returned position.
        let (Ok(idx) | Err(idx)) = self.find_slot(key, &mut ScratchBuf::new());
        self.insert_separator(idx, key, child)
    }

    // -------- child pointer array manipulation --------

    #[inline]
    /// Read the child pointer at index `idx` (`0..=key_count`).
    pub fn read_child_at(&self, idx: usize) -> Result<u64, PageError> {
        let offset = self.children_base() + idx * CHILD_ID_SIZE;
        if offset + CHILD_ID_SIZE > BUFFER_SIZE {
            return Err(PageError::IndexOutOfBounds {});
        }
        Ok(read_u64_le(&self.buf[offset..offset + CHILD_ID_SIZE]))
    }

    /// Write the child pointer at index `idx` (`0..=key_count`).
    #[inline]
    pub fn write_child_at(&mut self, idx: usize, child: u64) -> Result<(), PageError> {
        let offset = self.children_base() + idx * CHILD_ID_SIZE;
        if offset + CHILD_ID_SIZE > BUFFER_SIZE {
            return Err(PageError::IndexOutOfBounds {});
        }
        write_u64_le(&mut self.buf, offset, child);
        Ok(())
    }

    /// Write the leftmost child pointer (at index 0).
    #[inline]
    pub fn write_leftmost_child(&mut self, child: u64) -> Result<(), PageError> {
        self.write_child_at(0, child)
    }

    /// Replace the child pointer at idx with the provided child pointer
    #[inline]
    pub fn replace_child_at(&mut self, idx: usize, child: u64) -> Result<(), PageError> {
        self.write_child_at(idx, child)
    }

    /// Deletes the child pointer at `idx`. Call it right after
    /// [`Self::delete_key_at`], which removes a key but leaves its child, so
    /// the page holds `key_count() + 2` children. To remove a key with its
    /// right child in one step, use [`Self::delete_separator`].
    #[inline]
    pub fn delete_child_at(&mut self, idx: usize) -> Result<(), PageError> {
        let count = self.key_count() as usize + 2;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        self.children_shift_left_from(idx, count);
        Ok(())
    }

    /// Opens a gap at child `from` of the `count` stored, shifting it and the
    /// later ones right by one; the caller has checked there is room for
    /// `count + 1` children.
    fn children_shift_right_from(&mut self, from: usize, count: usize) {
        debug_assert!(from <= count);
        let base = self.children_base();
        let src = base + from * CHILD_ID_SIZE;
        let dst = base + (from + 1) * CHILD_ID_SIZE;
        let bytes = (count - from) * CHILD_ID_SIZE;
        self.buf.copy_within(src..src + bytes, dst);
    }

    /// Removes child `from` of the `count` stored, shifting the later ones left.
    fn children_shift_left_from(&mut self, from: usize, count: usize) {
        debug_assert!(from < count);
        let base = self.children_base();
        let src = base + (from + 1) * CHILD_ID_SIZE;
        let dst = base + from * CHILD_ID_SIZE;
        let bytes = (count - from - 1) * CHILD_ID_SIZE;
        self.buf.copy_within(src..src + bytes, dst);
    }

    // --------- key accessors ---------
    /// Return the *encoded key bytes* at index `idx`.
    #[inline]
    pub fn get_key_at(&self, idx: usize, scratch: &mut ScratchBuf) -> Result<&[u8], PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        Ok(self.key_fmt().decode_at(self.key_block(), idx, scratch))
    }

    // ---- splitting ----

    /// Moves keys `split_idx..` and the children to their right into the empty
    /// page `right`, keeping keys `..split_idx` and their children here.
    /// Returns the first key moved (`right`'s first key); the caller decides
    /// whether it is promoted or stays.
    pub fn split_off_into(
        &mut self,
        split_idx: usize,
        right: &mut Self,
    ) -> Result<Vec<u8>, PageError> {
        let key_count = self.key_count() as usize;
        if split_idx == 0 || split_idx >= key_count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let kb = self.key_block();

        // 1) ask the format to produce left/right key-block bytes
        let mut left_kb = Vec::new();
        let mut right_kb = Vec::new();
        self.key_fmt()
            .split_into(kb, split_idx, &mut left_kb, &mut right_kb);

        // 2) Before key_count changes, copy the children that move right.
        let mut moved_cldrn = Vec::with_capacity(key_count + 1 - split_idx);
        for i in split_idx..=key_count {
            moved_cldrn.push(self.read_child_at(i)?);
        }

        // 3) Replace this page's key block with the left part, moving the
        //    child array with it; the children that moved right are dropped by
        //    lowering the count.
        let old_len = kb.len();
        self.splice_keys(0..old_len, &left_kb, self.children_len());
        self.set_key_count(split_idx as u16);

        // 4) Init the right page with the right key-block
        {
            let ks_r = KEYS_START;
            right.buf[ks_r..ks_r + right_kb.len()].copy_from_slice(&right_kb);
            right.set_key_block_len(right_kb.len() as u16);
            right.set_key_count((key_count - split_idx) as u16);
        }

        // 5) Write the moved children into `right`.
        for (i, child_ptr) in moved_cldrn.iter().enumerate() {
            right.write_child_at(i, *child_ptr)?;
        }

        // 6) Return the first key of `right`.
        let mut scratch = ScratchBuf::new();
        let sep = self
            .key_fmt()
            .decode_at(right.key_block(), 0, &mut scratch)
            .to_vec();

        Ok(sep)
    }
}

impl Default for InternalPage {
    fn default() -> Self {
        Self::new(KeyFormat::Raw(raw::RawFormat)) // Default key format id is Raw
    }
}

// Tiny helper view handed to the KeyBlockFormat
struct PageKeyRun<'a> {
    body: &'a [u8],
    fmt: &'a dyn KeyBlockFormat,
}

impl PageKeyRun<'_> {
    fn seek(&self, needle: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.fmt.seek(self.body, needle, scratch)
    }
}

impl fmt::Debug for InternalPage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key_count = self.key_count() as usize;
        let key_block_len = self.key_block_len() as usize;
        let keys_end = self.keys_end();
        let children_base = self.children_base();
        let children_end = self.children_end();

        let mut dbg = f.debug_struct("InternalPage");
        dbg.field("fmt_id", &self.keyfmt_id())
            .field("keys", &key_count)
            .field("children", &(key_count + 1))
            .field("key_block_len", &key_block_len)
            .field("keys_end", &keys_end)
            .field("children_base", &children_base)
            .field("children_end", &children_end)
            .field("used_bytes", &children_end);

        let fmt_impl = self.key_fmt();
        let mut scratch = ScratchBuf::new();

        // key previews
        let mut previews: Vec<String> = Vec::new();
        let sample = key_count;
        for i in 0..sample {
            let k = fmt_impl.decode_at(self.key_block(), i, &mut scratch);
            previews.push(crate::page::hex(k));
        }
        dbg.field("keys_preview(hex)", &previews);
        // children previews
        let mut previews: Vec<String> = Vec::new();
        let sample = (key_count + 1).min(10);
        for i in 0..sample {
            let k = self.read_child_at(i);
            previews.push(k.map(|c| c.to_string()).unwrap_or_default());
        }
        dbg.field("children_preview", &previews);

        dbg.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;

    /// The reserved checksum field stays 0 while the page fills up.
    #[test]
    fn reserved_checksum_stays_zero() {
        let checksum = |p: &InternalPage| {
            p.as_bytes()[crate::page::PAGE_CHECKSUM_OFFSET..crate::page::PAGE_CHECKSUM_OFFSET + 4]
                .to_vec()
        };
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        assert_eq!(checksum(&page), [0; 4]);
        let mut i = 0u64;
        while page.insert_encoded(&i.to_be_bytes(), i + 1).is_ok() {
            i += 1;
        }
        assert!(i > 50, "page should hold many entries before filling");
        assert_eq!(checksum(&page), [0; 4]);
    }

    /// Replacing a key with a shorter one must not touch the keys after it
    /// or the child pointers (they used to be overwritten when the children
    /// moved before the keys).
    #[test]
    fn replace_key_with_shorter_and_longer_keeps_the_rest() {
        let keys: Vec<Vec<u8>> = vec![
            vec![b'a'; 50],
            vec![b'b'; 20],
            vec![b'c'; 20],
            vec![b'd'; 20],
        ];
        for (idx, new_len) in [(0, 5), (1, 3), (2, 1), (3, 2), (0, 300), (1, 120)] {
            let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
            page.write_leftmost_child(100).unwrap();
            for (i, k) in keys.iter().enumerate() {
                page.insert_encoded(k, 101 + i as u64).unwrap();
            }
            let new_key = vec![keys[idx][0]; new_len];
            page.replace_key_at(idx, &new_key).unwrap();
            let mut expect = keys.clone();
            expect[idx] = new_key;
            let scratch = &mut ScratchBuf::new();
            for (i, k) in expect.iter().enumerate() {
                assert_eq!(
                    page.get_key_at(i, scratch).unwrap(),
                    &k[..],
                    "idx {idx}, len {new_len}"
                );
            }
            for i in 0..=4 {
                assert_eq!(
                    page.read_child_at(i).unwrap(),
                    100 + i as u64,
                    "idx {idx}, len {new_len}"
                );
            }
        }
    }

    /// `push_front` into a page with room for exactly one more key and child
    /// must not write past the buffer (it shifted one child too many).
    #[test]
    fn push_front_into_a_page_with_exactly_enough_room() {
        // Raw entries are 2 + len bytes, children 8. Fill with 100-byte keys,
        // then size the pushed key to use the remaining space exactly.
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        page.write_leftmost_child(1).unwrap();
        let mut n = 0u64;
        let key = |i: u64| {
            let mut k = vec![b'm'; 92];
            k.extend_from_slice(&i.to_be_bytes());
            k
        };
        while page.used_bytes() + 2 * (102 + CHILD_ID_SIZE) <= BUFFER_SIZE {
            page.insert_encoded(&key(n), n + 2).unwrap();
            n += 1;
        }
        let room = BUFFER_SIZE - page.used_bytes() - CHILD_ID_SIZE - 2;
        page.push_front(&vec![b'a'; room], 999).unwrap();
        assert_eq!(page.used_bytes(), BUFFER_SIZE);
        let scratch = &mut ScratchBuf::new();
        assert_eq!(page.get_key_at(0, scratch).unwrap(), &vec![b'a'; room][..]);
        assert_eq!(page.read_child_at(0).unwrap(), 999);
        assert_eq!(page.read_child_at(1).unwrap(), 1);
        for i in 0..n {
            assert_eq!(
                page.get_key_at(i as usize + 1, scratch).unwrap(),
                &key(i)[..]
            );
            assert_eq!(page.read_child_at(i as usize + 2).unwrap(), i + 2);
        }
    }

    /// Fills a page with keys of the given lengths (key `i` sorts before key
    /// `i + 1`, child `i + 1` to its right), then splits it around a new key
    /// of `new_len` bytes at every position, checking both halves.
    fn check_split_with_separator(lens: &[usize], new_len: usize) {
        // Even ranks for existing keys, odd ranks for the new key, so the
        // new key can go between any two.
        let key = |rank: u64, len: usize| {
            let mut k = rank.to_be_bytes().to_vec();
            k.resize(len.max(8), 0xCD);
            k
        };
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        page.write_leftmost_child(1000).unwrap();
        let mut filled = 0;
        for (i, &len) in lens.iter().enumerate() {
            if page
                .insert_encoded(&key(2 * i as u64 + 2, len), i as u64 + 1)
                .is_err()
            {
                break;
            }
            filled += 1;
        }
        let scratch = &mut ScratchBuf::new();
        for pos in 0..=filled {
            let new_key = key(2 * pos as u64 + 1, new_len);
            let (left, right, promoted) = page.split_with_separator(pos, &new_key, 9999).unwrap();
            // Reassemble: left keys, promoted, right keys must be the
            // original sequence with the new key at `pos`.
            let mut expect_keys: Vec<Vec<u8>> = (0..filled)
                .map(|i| page.get_key_at(i, scratch).unwrap().to_vec())
                .collect();
            expect_keys.insert(pos, new_key.clone());
            let mut expect_children: Vec<u64> = (0..=filled)
                .map(|i| page.read_child_at(i).unwrap())
                .collect();
            expect_children.insert(pos + 1, 9999);

            let (lk, rk) = (left.key_count() as usize, right.key_count() as usize);
            assert!(lk >= 1 && rk >= 1, "pos {pos}: empty half");
            let mut keys = Vec::new();
            let mut children = Vec::new();
            for (half, n) in [(&left, lk), (&right, rk)] {
                assert!(half.used_bytes() <= BUFFER_SIZE);
                children.push(half.read_child_at(0).unwrap());
                for i in 0..n {
                    keys.push(half.get_key_at(i, scratch).unwrap().to_vec());
                    children.push(half.read_child_at(i + 1).unwrap());
                }
                if keys.len() == lk {
                    keys.push(promoted.clone());
                }
            }
            assert_eq!(keys, expect_keys, "pos {pos}");
            assert_eq!(children, expect_children, "pos {pos}");
        }
    }

    #[test]
    fn split_with_separator_fits_worst_cases() {
        use crate::bplustree::tree::MAX_KEY_LEN;
        let max = MAX_KEY_LEN;
        // Three maximum keys fill a page; split around a fourth.
        check_split_with_separator(&[max; 3], max);
        // Long keys bunched at the start or the end of short ones: a count
        // split leaves the long keys together in one half.
        let mut long_first = vec![max, max];
        long_first.extend([8; 200]);
        check_split_with_separator(&long_first, max);
        let mut long_last = vec![8; 150];
        long_last.extend([max, max]);
        check_split_with_separator(&long_last, max);
        // Short keys only, and a short new key into long keys.
        check_split_with_separator(&[8; 400], 8);
        check_split_with_separator(&[max; 3], 8);
        check_split_with_separator(&[700, 8, 1300, 8, 8, 1000, 8], max);
    }

    /// Deleting a separator from a full page must not read past the last
    /// child pointer. With 1,009-byte keys (1,001 + 8) four entries fill the
    /// buffer exactly, so a one-pointer overread would panic.
    #[test]
    fn delete_separator_from_full_page_keeps_children() {
        for len in [8usize, 100, 1001] {
            let key = |i: u64| {
                let mut k = vec![0xAB; len];
                k.extend_from_slice(&i.to_be_bytes());
                k
            };
            let mut full = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
            let mut n = 0u64;
            while full.insert_encoded(&key(n), n + 1).is_ok() {
                n += 1;
            }
            for del in [n - 1, 0, n / 2] {
                let mut page = full;
                page.delete_separator(del as usize).unwrap();
                let scratch = &mut ScratchBuf::new();
                let kept: Vec<u64> = (0..n).filter(|&i| i != del).collect();
                assert_eq!(page.key_count() as usize, kept.len());
                assert_eq!(page.read_child_at(0).unwrap(), 0, "len {len}, del {del}");
                for (pos, &i) in kept.iter().enumerate() {
                    assert_eq!(page.get_key_at(pos, scratch).unwrap(), key(i));
                    // Separator i's right child is i + 1.
                    assert_eq!(
                        page.read_child_at(pos + 1).unwrap(),
                        i + 1,
                        "len {len}, del {del}"
                    );
                }
            }
        }
    }

    /// Filling a page with long keys ends in `PageFull`, never a panic, and
    /// every key and child written before that stays readable.
    #[test]
    fn filling_with_long_keys_returns_page_full() {
        for len in [8usize, 100, 200, 333, 600] {
            let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
            let key = |i: u64| {
                let mut k = vec![0xAB; len];
                k.extend_from_slice(&i.to_be_bytes());
                k
            };
            let mut n = 0u64;
            let err = loop {
                match page.insert_encoded(&key(n), n + 1) {
                    Ok(()) => n += 1,
                    Err(e) => break e,
                }
            };
            assert!(matches!(err, PageError::PageFull {}), "len {len}: {err:?}");
            assert!(page.used_bytes() <= BUFFER_SIZE, "len {len}");
            let scratch = &mut ScratchBuf::new();
            for i in 0..n {
                assert_eq!(page.get_key_at(i as usize, scratch).unwrap(), key(i));
                assert_eq!(page.read_child_at(i as usize + 1).unwrap(), i + 1);
            }
        }
    }

    #[test]
    fn test_internal_page() {
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let key = b"test_key";
        let child = 42;

        // Insert an entry
        assert!(page.insert_encoded(key, child).is_ok());

        let scratch = &mut ScratchBuf::new();
        // Retrieve the entry
        let retrieved_key = page.get_key_at(0, scratch).unwrap();
        let retrieved_child = page.read_child_at(1).unwrap();
        assert_eq!(
            String::from_utf8(retrieved_key.to_vec()),
            String::from_utf8(key.to_vec())
        );
        assert_eq!(retrieved_child, child);
    }

    #[test]
    fn test_internal_page_multiples() {
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let mut keys: Vec<String> = Vec::new();
        let iterations = 10;
        let scratch = &mut ScratchBuf::new();

        page.write_leftmost_child(0).unwrap(); // first child

        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            keys.push(key.clone());
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }
        // Retrieve the entries
        for (i, key) in keys.iter().enumerate().take(iterations) {
            let scratch = &mut ScratchBuf::new();
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
        }
    }

    #[test]
    fn test_internal_page_random_inserts() {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let iterations = 10;
        let scratch = &mut ScratchBuf::new();

        page.write_leftmost_child(0).unwrap(); // first child
        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }
        let key = "SomeKeyWithRandomSize";
        let idx_rand = rng.gen_range(0..iterations - 1) as usize;
        let res = page.insert_separator(idx_rand as usize, key.as_bytes(), 999);
        assert!(res.is_ok());
        let retrieved_value = page.read_child_at(idx_rand + 1).unwrap();
        let retrieved_key = page.get_key_at(idx_rand, scratch).unwrap();
        assert_eq!(retrieved_value, 999);
        assert_eq!(retrieved_key, key.as_bytes());
    }

    #[test]
    fn test_internal_page_replaces() {
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let iterations = 10;
        let scratch = &mut ScratchBuf::new();

        page.write_leftmost_child(0).unwrap(); // first child
        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }

        for i in 0..iterations {
            let new_key = format!("new_key{i}");
            assert!(page.replace_key_at(i, new_key.as_bytes()).is_ok());
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, new_key.as_bytes());
        }
    }

    #[test]
    fn test_internal_page_pop_last() {
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let iterations = 10;
        let scratch = &mut ScratchBuf::new();

        page.write_leftmost_child(0).unwrap(); // first child
        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }

        for i in (0..iterations).rev() {
            let mut expected_key = format!("key{i}");
            for _j in 0..i {
                write!(expected_key, "key{i}").unwrap();
            }
            let popped_key = page.pop_last_key(scratch).unwrap();
            assert_eq!(popped_key, expected_key.as_bytes());
            assert_eq!(page.key_count(), i as u16);
        }
    }

    #[test]
    fn test_internal_page_removals() {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let scratch = &mut ScratchBuf::new();
        let iterations = 10;
        let mut keys: Vec<String> = Vec::new();

        page.write_leftmost_child(0).unwrap(); // first child

        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            keys.push(key.clone());
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }

        while page.key_count() > 0 {
            let bound = page.key_count() as usize - 1;
            let idx = rng.gen_range(0..=bound) as usize;
            assert!(page.delete_separator(idx).is_ok());
            if page.key_count() == 0 {
                break;
            }
            if idx >= page.key_count() as usize {
                assert!(page.get_key_at(idx, scratch).is_err());
                continue;
            }
            let retrieved_key = page.get_key_at(idx, scratch).unwrap();
            assert_ne!(retrieved_key, keys[idx].as_bytes());
        }
    }

    #[test]
    fn test_delete_key_at() {
        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let scratch = &mut ScratchBuf::new();
        let iterations = 10;
        let mut keys: Vec<String> = Vec::new();

        page.write_leftmost_child(0).unwrap(); // first child

        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            keys.push(key.clone());
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }

        while page.key_count() > 0 {
            let bound = page.key_count() as usize - 1;
            let idx = bound; // always delete last key
            let deleted_key = page.delete_key_at(idx, scratch).unwrap();
            assert_eq!(deleted_key, keys[idx].as_bytes());
            if page.key_count() == 0 {
                break;
            }
            if idx >= page.key_count() as usize {
                assert!(page.get_key_at(idx, scratch).is_err());
                continue;
            }
            let retrieved_key = page.get_key_at(idx, scratch).unwrap();
            assert_ne!(retrieved_key, keys[idx].as_bytes());
        }
    }

    #[test]
    fn test_internal_page_split() {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        let mut page = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let scratch = &mut ScratchBuf::new();
        let iterations = 10;
        let mut keys: Vec<String> = Vec::new();
        let mut children: Vec<u64> = Vec::new();

        page.write_leftmost_child(0).unwrap(); // first child

        for i in 0..iterations {
            let mut key = format!("key{i}");
            for _j in 0..i {
                write!(key, "key{i}").unwrap();
            }
            keys.push(key.clone());
            children.push(i as u64 + 1);
            assert!(
                page.insert_separator(i, key.as_bytes(), i as u64 + 1)
                    .is_ok()
            );
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, key.as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, i as u64 + 1);
        }

        let mut right = InternalPage::new(KeyFormat::Raw(raw::RawFormat));
        let split_idx = rng.gen_range(1..(page.key_count() as usize - 1));

        let sep = page.split_off_into(split_idx, &mut right).unwrap();
        let separator = right.get_key_at(0, scratch).unwrap();

        let scratch = &mut ScratchBuf::new();
        for i in 0..split_idx {
            let retrieved_key = page.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, keys[i].as_bytes());
            let retrieved_child = page.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, children[i]);
        }

        let scratch = &mut ScratchBuf::new();
        for i in 0..(right.key_count() as usize) {
            let retrieved_key = right.get_key_at(i, scratch).unwrap();
            assert_eq!(retrieved_key, keys[split_idx + i].as_bytes());
            let retrieved_child = right.read_child_at(i + 1).unwrap();
            assert_eq!(retrieved_child, children[split_idx + i]);
        }

        assert_eq!(sep, separator);
    }
}
