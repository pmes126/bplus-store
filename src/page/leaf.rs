//! `page::leaf` — slotted leaf page with pluggable key-block format.
//!
//! Layout (in a `PAGE_SIZE` buffer):
//!   [ header ][ KEY BLOCK ][ SLOT DIR ][     FREE     ][ VALUE ARENA ↓ from page end ]
//!    0        ^            ^ `slots_base`                 ^ `values_hi` moves downwards
//!             `keys_end` = HEADER + `key_block_len`
//!             `slots_end` = `keys_end` + `key_count` * `SLOT_SIZE`
//!
//! Invariants:
//! - `slots_end` <= `values_hi` <= `PAGE_SIZE`
//! - `key_count` == number of slots
//! - slot i stores {`val_off`, `val_len`} into VALUE ARENA (values themselves are append-only, compacted lazily)

// Offsets and lengths are stored as u16: every value is bounded by the
// 4 KB page (PAGE_SIZE is pinned by a compile-time assertion).
#![allow(clippy::cast_possible_truncation)]

use zerocopy::{AsBytes, FromBytes, FromZeroes};

// Hook these to your actual crate paths:
use crate::keyfmt::KeyBlockFormat; // use the trait and resolve by id
use crate::keyfmt::KeyFormat; // use the trait and resolve by id
use crate::keyfmt::ScratchBuf;
use crate::keyfmt::resolve_key_format; // you implement: u8 -> &'static dyn KeyBlockFormat
use crate::layout::PAGE_SIZE; // const PAGE_SIZE: usize
use crate::page::LEAF_NODE_TAG;
use crate::page::PageError;

use std::convert::TryInto;
use std::fmt;
use std::fmt::Debug;

#[inline]
fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline]
fn write_u16_le(buf: &mut [u8], off: usize, v: u16) {
    let b = v.to_le_bytes();
    buf[off..off + 2].copy_from_slice(&b); // <-- write only the 2 bytes at `off`
}

// Slot directory item at the end of the page.
#[repr(C)]
#[derive(Clone, Copy, AsBytes, FromZeroes, FromBytes, Debug)]
struct LeafSlot {
    val_off: u16,
    val_len: u16,
}
pub(crate) const SLOT_SIZE: usize = core::mem::size_of::<LeafSlot>();
const LEN_SIZE: usize = std::mem::size_of::<u16>();
const OFF_SIZE: usize = std::mem::size_of::<u16>();

// Borrowed/mutable view over a leaf page buffer.
#[repr(C)]
#[derive(Clone, Copy, AsBytes, FromZeroes, FromBytes, Debug)]
pub struct Header {
    kind: u8,
    keyfmt_id: u8,
    key_count: u16,
    key_block_len: u16,
    values_hi: u16,
    /// Reserved: written as 0 and not read.
    checksum: u32,
}

pub(crate) const HEADER_SIZE: usize = std::mem::size_of::<Header>();
const _: () = assert!(std::mem::offset_of!(Header, checksum) == crate::page::PAGE_CHECKSUM_OFFSET);
const _: () = assert!(HEADER_SIZE == 12);
pub(crate) const BUFFER_SIZE: usize = PAGE_SIZE - HEADER_SIZE;
/// Offset of the key block in `buf` (which starts after the header).
const KEYS_START: usize = 0;

// Borrowed/mutable view over a leaf page buffer.
#[repr(C)]
#[derive(Clone, Copy, AsBytes, FromZeroes, FromBytes)]
pub struct LeafPage {
    header: Header,
    buf: [u8; BUFFER_SIZE],
}

impl LeafPage {
    pub fn new(keyfmt_id: KeyFormat) -> Self {
        Self {
            header: Header {
                kind: LEAF_NODE_TAG,
                keyfmt_id: keyfmt_id.id(),
                key_count: 0u16,
                key_block_len: 0u16,
                values_hi: BUFFER_SIZE as u16, // the hi address within buf where values start
                checksum: 0,
            },
            buf: [0u8; PAGE_SIZE - HEADER_SIZE],
        }
    }

    #[inline]
    pub fn from_bytes(buf: &[u8; PAGE_SIZE]) -> Result<&Self, PageError> {
        Self::ref_from(buf).ok_or_else(|| PageError::FromBytesError {
            msg: "Failed to convert bytes to LeafPage".to_string(),
        })
    }

    /// Checks that the header and slots describe a well-formed page: a known
    /// key format, a key block of exactly `key_count` keys, a slot directory
    /// that ends before the value arena, and every value inside the page.
    /// Run on every page read from disk; a page this code wrote always passes.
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
        let (keys_end, values_hi) = (self.keys_end(), self.values_hi_usize());
        let slots_end = keys_end + count * SLOT_SIZE;
        if slots_end > values_hi || values_hi > BUFFER_SIZE {
            return bad(format!(
                "leaf layout: slots end at {slots_end}, values start at {values_hi}"
            ));
        }
        if !fmt.as_dyn().validate(&self.buf[..keys_end], count) {
            return bad(format!("leaf key block does not hold {count} keys"));
        }
        let mut total = 0usize;
        for i in 0..count {
            let s = self.read_slot(i)?;
            let (off, len) = (s.val_off as usize, s.val_len as usize);
            if off < values_hi || off + len > BUFFER_SIZE {
                return bad(format!(
                    "leaf slot {i}: value {off}+{len} outside the arena"
                ));
            }
            total += len;
        }
        // compact_values packs every value below BUFFER_SIZE; they must fit.
        if total > BUFFER_SIZE - slots_end {
            return bad(format!(
                "leaf values total {total} bytes, more than the page holds"
            ));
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

    #[cfg(test)]
    #[inline]
    pub const fn kind(&self) -> u8 {
        self.header.kind
    }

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
    const fn values_hi_usize(&self) -> usize {
        self.header.values_hi as usize
    }

    #[inline]
    const fn set_values_hi(&mut self, off: u16) {
        self.header.values_hi = off;
    }

    #[inline]
    const fn keys_end(&self) -> usize {
        self.key_block_len() as usize
    }

    #[inline]
    const fn slots_base(&self) -> usize {
        self.keys_end()
    }

    #[inline]
    const fn slots_end(&self) -> usize {
        self.slots_base() + self.key_count() as usize * SLOT_SIZE
    }

    /// Returns the number of bytes consumed by keys, slots, and values (excludes header).
    pub const fn used_bytes(&self) -> usize {
        let key_block = self.key_block_len() as usize;
        let slots = self.key_count() as usize * SLOT_SIZE;
        let values = BUFFER_SIZE - self.values_hi_usize();
        key_block + slots + values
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

    // Lightweight view for calling the format
    #[cfg(test)]
    fn key_run(&self) -> PageKeyRun<'_> {
        PageKeyRun {
            body: self.key_block(),
            fmt: self.key_fmt(),
        }
    }

    // ---- search ----
    /// Lower bound on encoded key bytes; returns insertion index.
    pub fn lower_bound(&self, key_enc: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.key_fmt().seek(self.key_block(), key_enc, scratch)
    }

    /// Find slot for encoded key bytes; returns Result(idx existing, idx insertion).
    #[cfg(test)]
    pub fn find_slot(&self, key_enc: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.key_run().seek(key_enc, scratch)
    }

    // -------- value access --------

    /// Reads a value at a specific index.
    pub fn read_value_at(&self, idx: usize) -> Result<&[u8], PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        let slot = self.read_slot(idx)?;
        let off = slot.val_off as usize;
        let len = slot.val_len as usize;
        let lo = self.values_hi_usize();
        if off < lo {
            return Err(PageError::CorruptedData {
                msg: format!("slot offset {off} outside bounds"),
            });
        }
        Ok(&self.buf[off..off + len])
    }

    /// Overwrite metadata to point to a new location (doesn't move the old bytes).
    pub fn overwrite_slot_at(
        &mut self,
        idx: usize,
        val_off: u16,
        val_len: u16,
    ) -> Result<(), PageError> {
        debug_assert!(idx < self.key_count() as usize);
        self.write_slot(idx, LeafSlot { val_off, val_len })
    }

    // -------- slot access --------
    // -------- insert (encoded key & value) --------
    /// insert encoded key bytes and value bytes at index `idx`
    pub fn insert_at(
        &mut self,
        idx: usize,
        key_enc: &[u8],
        val_bytes: &[u8],
    ) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx > count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .insert_plan(self.key_block(), idx, key_enc, &mut ScratchBuf::new());
        // One more key, slot and value.
        let keys_end_new = self.keys_end() - range.len() + repl.len();
        self.make_room(keys_end_new + (count + 1) * SLOT_SIZE, val_bytes.len())?;
        self.splice_keys(range, &repl, count * SLOT_SIZE);
        let (val_off, val_len) = self.alloc_value_tail(val_bytes)?;
        self.slot_dir_insert(idx, LeafSlot { val_off, val_len })?;
        self.set_key_count(count as u16 + 1);
        Ok(())
    }

    /// insert or overwrite by encoded key bytes and  value bytes
    #[cfg(test)]
    pub fn insert_encoded(&mut self, key_enc: &[u8], val_bytes: &[u8]) -> Result<(), PageError> {
        // 1) find position
        let mut scratch = ScratchBuf::new();

        let idx = match self.find_slot(key_enc, &mut scratch) {
            Ok(idx) => {
                self.overwrite_value_at(idx, val_bytes)?;
                return Ok(());
            }
            Err(idx) => idx, // not found, use insertion point
        };
        debug_assert!(idx <= self.key_count() as usize);
        self.insert_at(idx, key_enc, val_bytes)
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
        let keys_end_new = self.keys_end() - range.len() + repl.len();
        self.make_room(keys_end_new + count * SLOT_SIZE, 0)?;
        self.splice_keys(range, &repl, count * SLOT_SIZE);
        Ok(())
    }

    /// delete key and return its encoded bytes at index `idx`
    pub fn delete_key_at(&mut self, idx: usize, _scratch: &mut [u8]) -> Result<Vec<u8>, PageError> {
        let count = self.key_count() as usize;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let mut scratch = ScratchBuf::new();
        let key = self
            .key_fmt()
            .decode_at(self.key_block(), idx, &mut scratch)
            .to_vec();
        let (range, repl) = self
            .key_fmt()
            .delete_plan(self.key_block(), idx, &mut scratch);
        self.splice_keys(range, &repl, count * SLOT_SIZE);
        self.set_key_count(count as u16 - 1);
        Ok(key)
    }

    /// Overwrites the value at index `idx`.
    ///
    /// A value no larger than the old one is written in place. A larger one is
    /// appended to the arena; if it does not fit, the page is compacted with
    /// the old value left out, so its bytes are reclaimed. `PageFull` means the
    /// live entries with the new value do not fit; the page is then unchanged.
    pub fn overwrite_value_at(&mut self, idx: usize, val_bytes: &[u8]) -> Result<(), PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        let old = self.read_slot(idx)?;
        if val_bytes.len() <= old.val_len as usize {
            let off = old.val_off as usize;
            self.buf[off..off + val_bytes.len()].copy_from_slice(val_bytes);
            return self.overwrite_slot_at(idx, old.val_off, val_bytes.len() as u16);
        }
        if self.values_hi_usize().saturating_sub(val_bytes.len()) < self.slots_end() {
            // Drop the old value from the arena, then compact.
            let old_bytes =
                self.buf[old.val_off as usize..(old.val_off + old.val_len) as usize].to_vec();
            self.overwrite_slot_at(idx, old.val_off, 0)?;
            self.compact_values()?;
            if self.values_hi_usize().saturating_sub(val_bytes.len()) < self.slots_end() {
                // Restore the old value; it fit before compaction, so it fits now.
                let (off, len) = self.alloc_value_tail(&old_bytes)?;
                self.overwrite_slot_at(idx, off, len)?;
                return Err(PageError::PageFull {});
            }
        }
        let (val_off, val_len) = self.alloc_value_tail(val_bytes)?;
        self.overwrite_slot_at(idx, val_off, val_len)
    }

    /// Ensures `val_len` bytes fit between `slots_end` and the value arena,
    /// compacting the arena (reclaiming bytes of overwritten or removed values)
    /// if that is what it takes. `PageFull` if the live data cannot fit.
    fn make_room(&mut self, slots_end: usize, val_len: usize) -> Result<(), PageError> {
        let fits = |p: &Self| {
            p.values_hi_usize()
                .checked_sub(val_len)
                .is_some_and(|hi| hi >= slots_end)
        };
        if fits(self) {
            return Ok(());
        }
        self.compact_values()?;
        if fits(self) {
            Ok(())
        } else {
            Err(PageError::PageFull {})
        }
    }

    /// Append a key, value  pair, can be used during bulk loading.
    pub fn append(&mut self, key_enc: &[u8], val: &[u8]) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        let (range, repl) =
            self.key_fmt()
                .insert_plan(self.key_block(), count, key_enc, &mut ScratchBuf::new());
        let keys_end_new = self.keys_end() - range.len() + repl.len();
        self.make_room(keys_end_new + (count + 1) * SLOT_SIZE, val.len())?;
        self.splice_keys(range, &repl, count * SLOT_SIZE);
        let (val_off, val_len) = self.alloc_value_tail(val)?;
        self.write_slot(count, LeafSlot { val_off, val_len })?;
        self.set_key_count(count as u16 + 1);
        Ok(())
    }

    /// Return the *encoded key bytes* at index `idx`.
    pub fn get_key_at<'s>(
        &'s self,
        idx: usize,
        scratch: &mut ScratchBuf,
    ) -> Result<&'s [u8], PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        Ok(self.key_fmt().decode_at(self.key_block(), idx, scratch))
    }

    /// Return (`encoded_key`, `value_bytes`) at index `idx`.
    pub fn get_kv_at<'s>(
        &'s self,
        idx: usize,
        scratch: &'s mut ScratchBuf,
    ) -> Result<(&'s [u8], &'s [u8]), PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        let k = self.get_key_at(idx, scratch)?;
        let v = self.read_value_at(idx)?;
        Ok((k, v))
    }

    // -------- delete (by index) --------

    /// Delete key and value at index `idx`.
    pub fn delete_at(&mut self, idx: usize) -> Result<(), PageError> {
        let count = self.key_count() as usize;
        if idx >= count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let (range, repl) =
            self.key_fmt()
                .delete_plan(self.key_block(), idx, &mut ScratchBuf::new());
        // Drop slot idx, leaving `count - 1` slots to move with the keys.
        self.slot_dir_remove(idx)?;
        self.splice_keys(range, &repl, (count - 1) * SLOT_SIZE);
        self.set_key_count(count as u16 - 1);
        self.compact_values()
    }

    /// Splices the key block (see [`crate::page::splice_key_block`]), moving
    /// the first `tail_len` bytes of the slot directory with it, and records
    /// the new length.
    fn splice_keys(&mut self, range: std::ops::Range<usize>, repl: &[u8], tail_len: usize) {
        let (start, len) = (KEYS_START, self.key_block_len() as usize);
        let new_len =
            crate::page::splice_key_block(&mut self.buf, start, len, tail_len, range, repl);
        self.set_key_block_len(new_len as u16);
    }

    // -------- compaction (optional) --------

    /// Pack value bytes tightly at the end and fix slot offsets. Should be called periodiacally
    /// after deletes and before merges.
    pub fn compact_values(&mut self) -> Result<(), PageError> {
        let n = self.key_count() as usize;
        if n == 0 {
            self.set_values_hi(BUFFER_SIZE as u16);
            return Ok(());
        }
        let mut dst = BUFFER_SIZE;
        // 1) Snapshot all (slot_index, off, len)
        let mut items: Vec<(usize, usize, usize)> = Vec::with_capacity(n);
        for i in 0..n {
            let s = self.read_slot(i)?;
            items.push((i, s.val_off as usize, s.val_len as usize));
        }

        // 2) Sort by old offset ASC (we'll iterate DESC to move toward higher addresses)
        items.sort_unstable_by_key(|&(_, off, _)| off);
        for &(idx, off, len) in items.iter().rev() {
            dst -= len;
            self.buf.copy_within(off..off + len, dst);
            // update slot
            self.write_slot(
                idx,
                LeafSlot {
                    val_off: dst as u16,
                    val_len: len as u16,
                },
            )?;
        }
        self.set_values_hi(dst as u16);
        Ok(())
    }

    // ====== internals ======
    // ---- slot dir ops ----

    const fn slot_off_for(&self, idx: usize) -> usize {
        self.slots_base() + idx * SLOT_SIZE
    }

    fn read_slot(&self, idx: usize) -> Result<LeafSlot, PageError> {
        if idx >= self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        let base = self.slot_off_for(idx);
        Ok(LeafSlot {
            val_off: read_u16_le(&self.buf, base),
            val_len: read_u16_le(&self.buf, base + OFF_SIZE),
        })
    }

    fn write_slot(&mut self, idx: usize, slot: LeafSlot) -> Result<(), PageError> {
        if idx > self.key_count() as usize {
            return Err(PageError::IndexOutOfBounds {});
        }
        let base = self.slot_off_for(idx);
        write_u16_le(&mut self.buf, base, slot.val_off);
        write_u16_le(&mut self.buf, base + OFF_SIZE, slot.val_len);
        Ok(())
    }

    fn slot_dir_insert(&mut self, idx: usize, slot: LeafSlot) -> Result<(), PageError> {
        let kc = self.key_count() as usize;
        if idx > kc {
            return Err(PageError::IndexOutOfBounds {});
        }
        // shift right by one entry
        let base = self.slots_base();
        let from = base + idx * SLOT_SIZE;
        let to = base + kc * SLOT_SIZE;
        self.buf.copy_within(from..to, from + SLOT_SIZE);
        // write new
        write_u16_le(&mut self.buf, from, slot.val_off);
        write_u16_le(&mut self.buf, from + LEN_SIZE, slot.val_len);
        Ok(())
    }

    // Remove slot at idx, shifting left.
    // |-- idx --|-- idx+1 --| ... |-- last --|
    // |len off  |len off    | ... |len off   |
    // |<---------- kc * SLOT_SIZE ----------->|
    fn slot_dir_remove(&mut self, idx: usize) -> Result<(), PageError> {
        let kc = self.key_count() as usize;
        if idx >= kc {
            return Err(PageError::IndexOutOfBounds {});
        }
        let base = self.slots_base(); // keys_end

        if idx == kc - 1 {
            // last slot, nothing to shift, just zero it (optional)
            return Ok(());
        }

        let from = base + (idx + 1) * SLOT_SIZE;
        let to = base + (kc) * SLOT_SIZE;
        let dest = base + idx * SLOT_SIZE;
        // shift left by one
        self.buf.copy_within(from..to, dest);
        // zero last slot (optional)
        Ok(())
    }

    // ---- value arena ----

    // Allocate value at tail **below current slots** (uses header.values_hi and slot count).
    fn alloc_value_tail(&mut self, val: &[u8]) -> Result<(u16, u16), PageError> {
        let val_len = val.len();
        let new_hi = self
            .values_hi_usize()
            .checked_sub(val_len)
            .ok_or(PageError::PageFull {})?;
        if new_hi < self.slots_end() {
            return Err(PageError::PageFull {});
        }
        self.buf[new_hi..new_hi + val_len].copy_from_slice(val);
        self.set_values_hi(new_hi as u16);
        Ok((new_hi as u16, val_len as u16))
    }

    // ---- splitting ----

    /// Split this leaf into `right`, returning the encoded separator (first key of `right`).
    /// Does *not* decode all keys; the format handles right-block fixups internally.
    /// The original page keeps all keys/values below `split_idx`, the `right` page gets the rest.
    pub fn split_off_into(
        &mut self,
        split_idx: usize,
        right: &mut Self,
    ) -> Result<Vec<u8>, PageError> {
        let key_count = self.key_count() as usize;
        // Both halves keep at least one key.
        if split_idx == 0 || split_idx >= key_count {
            return Err(PageError::IndexOutOfBounds {});
        }
        let kb = self.key_block(); // entries region only

        // 1) ask the format to produce left/right key-block bytes
        let mut left_kb = Vec::new();
        let mut right_kb = Vec::new();
        self.key_fmt()
            .split_into(kb, split_idx, &mut left_kb, &mut right_kb);

        // 2) BEFORE we change key_count, snapshot the slots for the right side
        let mut moved_slots = Vec::with_capacity(key_count - split_idx);
        for i in split_idx..key_count {
            moved_slots.push(self.read_slot(i)?);
        }

        // 3) Replace this page's key block with the left part, moving the slot
        //    directory with it; the slots that moved right are dropped by
        //    lowering the count.
        let old_len = kb.len();
        self.splice_keys(0..old_len, &left_kb, key_count * SLOT_SIZE);
        self.set_key_count(split_idx as u16);

        // 4) Init the right page with the right key-block
        {
            let ks_r = KEYS_START;
            right.buf[ks_r..ks_r + right_kb.len()].copy_from_slice(&right_kb);
            right.set_key_block_len(right_kb.len() as u16);
            right.set_key_count((key_count - split_idx) as u16);
        }

        // 5) Copy values referenced by moved slots into the right page's value arena,
        //    and write its slot dir in-order. Step 6 reclaims them on the left.
        for (i, slot) in moved_slots.iter().enumerate() {
            let off = slot.val_off as usize;
            let len = slot.val_len as usize;
            let v = &self.buf[off..off + len];
            let (new_off, new_len) = right.alloc_value_tail(v)?;
            right.write_slot(
                i,
                LeafSlot {
                    val_off: new_off,
                    val_len: new_len,
                },
            )?;
        }

        // 6) Reclaim the moved values' bytes, now garbage in the left arena.
        self.compact_values()?;

        // 7) Separator = first key of right page (encoded key bytes)
        let mut scratch = ScratchBuf::new();
        let sep = self
            .key_fmt()
            .decode_at(right.key_block(), 0, &mut scratch)
            .to_vec();

        Ok(sep)
    }
}

// Tiny helper view handed to the KeyBlockFormat
#[cfg(test)]
struct PageKeyRun<'a> {
    body: &'a [u8],
    fmt: &'a dyn KeyBlockFormat,
}

#[cfg(test)]
impl PageKeyRun<'_> {
    fn seek(&self, needle: &[u8], scratch: &mut ScratchBuf) -> Result<usize, usize> {
        self.fmt.seek(self.body, needle, scratch)
    }
}

impl fmt::Debug for LeafPage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys_end = self.keys_end();
        let slots_base = self.slots_base();
        let slots_end = self.slots_end();
        let values_hi = self.values_hi_usize();
        let key_count = self.key_count() as usize;
        let key_block_len = self.key_block_len() as usize;
        let alternate = f.alternate();

        let mut dbg = f.debug_struct("LeafPage");
        dbg.field("fmt_id", &self.keyfmt_id())
            .field("keys", &key_count)
            .field("key_block_len", &key_block_len)
            .field("keys_end", &keys_end)
            .field("slots_base", &slots_base)
            .field("slots_end", &slots_end)
            .field("values_hi", &values_hi)
            .field("free_bytes", &values_hi.saturating_sub(slots_end));

        // Pretty mode: show a tiny preview
        if alternate {
            // first few keys (encoded previews)
            let fmt_impl = self.key_fmt();
            let mut scratch = ScratchBuf::new();
            let mut previews: Vec<String> = Vec::new();
            let sample = key_count.min(4);
            for i in 0..sample {
                let k = fmt_impl.decode_at(self.key_block(), i, &mut scratch);
                previews.push(crate::page::hex(k));
            }
            dbg.field("keys_preview(hex)", &previews);

            // first few value lengths
            let mut v_lens: Vec<usize> = Vec::new();
            for i in 0..sample {
                if let Ok(slot) = self.read_slot(i) {
                    v_lens.push(slot.val_len as usize);
                }
            }
            dbg.field("value_lens", &v_lens);
        }

        dbg.finish()
    }
}

// ---- tests ----
#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyfmt::raw::RawFormat;
    use crate::page::PAGE_CHECKSUM_OFFSET;

    fn make_page() -> LeafPage {
        LeafPage::new(KeyFormat::Raw(RawFormat))
    }

    #[test]
    fn test_insert_and_get() {
        let mut page = make_page();
        let keys = ["apple", "banana", "blueberry", "cherry"];
        let values = ["red", "yellow", "blue", "dark red"];

        let kv_len = keys.len();

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }

        let mut scratch = ScratchBuf::new();

        for i in 0..kv_len {
            let idx = page
                .lower_bound(keys[i].as_bytes(), &mut scratch)
                .expect("inserted value not found");
            let val = page.read_value_at(idx).expect("Could not read value");
            assert_eq!(*values[i].as_bytes(), *val);
        }
    }

    #[test]
    fn test_get_key_at_idx() {
        let mut page = make_page();

        let keys = ["apple", "banana", "blueberry", "cherry"];
        let values = ["red", "yellow", "blue", "dark red"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }
        let mut scratch = ScratchBuf::new();

        for k in &keys {
            let idx = page.lower_bound(k.as_bytes(), &mut scratch);
            let (Ok(s) | Err(s)) = idx;
            let key = page
                .get_key_at(s, &mut scratch)
                .expect("Could not retrieve key");
            assert_eq!(*k.as_bytes(), *key);
        }
    }

    #[test]
    fn test_get_kv_at_idx() {
        let mut page = make_page();
        let keys = ["apple", "cherry", "banana", "blueberry"];
        let values = ["red", "dark red", "yellow", "blue"];
        let keys_sorted = ["apple", "banana", "blueberry", "cherry"];
        let values_sorted = ["red", "yellow", "blue", "dark red"];

        let kv_len = keys.len();

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }

        let mut scratch = ScratchBuf::new();

        for i in 0..kv_len {
            let key = page
                .get_key_at(i, &mut scratch)
                .expect("Cannot retrieve key at idx");
            assert_eq!(*keys_sorted[i].as_bytes(), *key);
            let (k, v) = page
                .get_kv_at(i, &mut scratch)
                .expect("Cannot retrieve KV entry at idx");
            assert_eq!(*keys_sorted[i].as_bytes(), *k);
            assert_eq!(*values_sorted[i].as_bytes(), *v);
        }
    }

    #[test]
    fn test_delete() {
        let mut page = make_page();
        let keys = ["apple", "banana", "cherry"];
        let values = ["red", "yellow", "dark red"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }

        page.delete_at(1).unwrap();

        let mut scratch = ScratchBuf::new();
        assert_eq!(page.key_count(), 2);
        let (ke0, ve0) = page.get_kv_at(0, &mut scratch).unwrap();

        assert_eq!(ke0, b"apple");
        assert_eq!(ve0, b"red");

        let (ke1, ve1) = page.get_kv_at(1, &mut scratch).unwrap();
        assert_eq!(ke1, b"cherry");
        assert_eq!(ve1, b"dark red");

        page.delete_at(1).unwrap();
        let res = page.get_kv_at(1, &mut scratch);
        assert!(res.is_err());

        let (ke0, ve0) = page.get_kv_at(0, &mut scratch).unwrap();
        assert_eq!(ke0, b"apple");
        assert_eq!(ve0, b"red");
    }

    /// The reserved checksum field stays 0 while the page fills up: no page
    /// operation writes into the header bytes a future verifier will own.
    #[test]
    fn reserved_checksum_stays_zero() {
        let checksum =
            |p: &LeafPage| p.as_bytes()[PAGE_CHECKSUM_OFFSET..PAGE_CHECKSUM_OFFSET + 4].to_vec();
        let mut page = make_page();
        assert_eq!(checksum(&page), [0; 4]);
        let mut i = 0u32;
        while page.insert_encoded(&i.to_be_bytes(), &[0xFF; 32]).is_ok() {
            i += 1;
        }
        assert!(i > 50, "page should hold many entries before filling");
        assert_eq!(checksum(&page), [0; 4]);
    }

    #[test]
    fn test_split_off() {
        let mut page = make_page();
        let mut new_page = make_page();
        let keys = ["apple", "avocado", "banana", "cherry", "date"];
        let values = ["red", "green", "yellow", "dark red", "brown"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }
        page.split_off_into(2, &mut new_page).unwrap();
        assert_eq!(page.kind(), LEAF_NODE_TAG);
        let mut scratch = ScratchBuf::new();
        assert_eq!(page.key_count(), 2);
        assert_eq!(new_page.key_count(), 3);

        let (ke0, ve0) = page.get_kv_at(0, &mut scratch).unwrap();
        assert_eq!(ke0, b"apple");
        assert_eq!(ve0, b"red");

        let (ke1, ve1) = page.get_kv_at(1, &mut scratch).unwrap();
        assert_eq!(ke1, b"avocado");
        assert_eq!(ve1, b"green");

        // new page, values  in it are (split_ix=2, inclusive): banana, cherry, date
        let (ke2, ve2) = new_page.get_kv_at(0, &mut scratch).unwrap();
        assert_eq!(ke2, b"banana");
        assert_eq!(ve2, b"yellow");
        let (ke3, ve3) = new_page.get_kv_at(1, &mut scratch).unwrap();
        assert_eq!(ke3, b"cherry");
        assert_eq!(ve3, b"dark red");
        let (ke4, ve4) = new_page.get_kv_at(2, &mut scratch).unwrap();
        assert_eq!(ke4, b"date");
        assert_eq!(ve4, b"brown");
    }

    #[test]
    fn test_replace_key() {
        let mut page = make_page();
        let keys = ["apple", "banana", "cherry"];
        let values = ["red", "yellow", "dark red"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k.as_bytes(), v.as_bytes()).unwrap();
        }

        // Replace "banana" with "blueberry"
        page.replace_key_at(1, b"blueberry").unwrap();

        let mut scratch = ScratchBuf::new();
        for (i, k) in ["apple", "blueberry", "cherry"].iter().enumerate() {
            let (ke, ve) = page.get_kv_at(i, &mut scratch).unwrap();
            assert_eq!(ke, k.as_bytes());
            assert_eq!(ve, values[i].as_bytes());
        }
    }

    #[test]
    fn test_append() {
        let mut page = make_page();
        let keys = ["apple", "banana", "cherry", "blueberry"];
        let values = ["red", "yellow", "dark red", "blue"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.append(k.as_bytes(), v.as_bytes()).unwrap();
        }

        let mut scratch = ScratchBuf::new();
        for (i, k) in keys.iter().enumerate() {
            let (ke, ve) = page.get_kv_at(i, &mut scratch).unwrap();
            assert_eq!(ke, k.as_bytes());
            assert_eq!(ve, values[i].as_bytes());
        }
    }

    #[test]
    fn test_compact_values() {
        let mut page = make_page();
        let keys: Vec<&[u8]> = vec![b"apple", b"banana", b"cherry"];
        let values: Vec<&[u8]> = vec![b"red", b"yellow", b"dark red"];

        for (k, v) in keys.iter().zip(values.iter()) {
            page.insert_encoded(k, v).unwrap();
        }

        // Overwrite "banana" value to a shorter one
        page.overwrite_value_at(1, b"blue").unwrap();

        // Compact values
        page.compact_values().unwrap();

        let mut scratch = ScratchBuf::new();
        for (i, k) in keys.iter().enumerate() {
            let (ke, ve) = page.get_kv_at(i, &mut scratch).unwrap();
            assert_eq!(ke, *k);
            if i == 1 {
                assert_eq!(ve, b"blue");
            } else {
                assert_eq!(ve, values[i]);
            }
        }
    }

    /// Replacing a key with a shorter one must not touch the keys after it
    /// or their values (the slot directory used to move over them first).
    #[test]
    fn replace_key_with_shorter_keeps_the_rest() {
        let mut page = make_page();
        let keys: Vec<Vec<u8>> = vec![vec![b'a'; 50], vec![b'b'; 20], vec![b'c'; 20]];
        for (i, k) in keys.iter().enumerate() {
            page.insert_encoded(k, &[i as u8; 10]).unwrap();
        }
        page.replace_key_at(0, &[b'a'; 4]).unwrap();
        let scratch = &mut ScratchBuf::new();
        let (k0, v0) = page.get_kv_at(0, scratch).unwrap();
        assert_eq!((k0, v0), (&[b'a'; 4][..], &[0u8; 10][..]));
        for (i, key) in keys.iter().enumerate().skip(1) {
            let (k, v) = page.get_kv_at(i, scratch).unwrap();
            assert_eq!(k, &key[..]);
            assert_eq!(v, &[i as u8; 10][..]);
        }
    }

    #[test]
    fn split_rejects_an_index_that_leaves_a_half_empty() {
        let mut page = make_page();
        for k in [b"a", b"b", b"c"] {
            page.insert_encoded(k, b"v").unwrap();
        }
        for idx in [0, 3, 4] {
            let mut copy = page;
            let mut right = make_page();
            assert!(matches!(
                copy.split_off_into(idx, &mut right),
                Err(PageError::IndexOutOfBounds {})
            ));
            assert_eq!(copy.key_count(), 3, "split at {idx} changed the page");
        }
    }

    /// Bytes of the value arena not referenced by any slot.
    fn garbage(page: &LeafPage) -> usize {
        let live: usize = (0..page.key_count() as usize)
            .map(|i| page.read_value_at(i).unwrap().len())
            .sum();
        BUFFER_SIZE - page.values_hi_usize() - live
    }

    #[test]
    fn overwrite_reclaims_old_value_bytes() {
        let mut page = make_page();
        page.insert_encoded(b"k", &[0u8; 1500]).unwrap();
        // Two values this size never fit side by side, so each overwrite
        // must reuse the old value's space.
        for i in 1..=50u8 {
            page.overwrite_value_at(0, &[i; 2000]).unwrap();
            page.overwrite_value_at(0, &[i; 1999]).unwrap(); // in place
            assert_eq!(page.read_value_at(0).unwrap(), &[i; 1999][..]);
        }
    }

    #[test]
    fn overwrite_that_cannot_fit_keeps_old_value() {
        let mut page = make_page();
        page.insert_encoded(b"a", &[1u8; 1800]).unwrap();
        page.insert_encoded(b"b", &[2u8; 1800]).unwrap();
        let err = page.overwrite_value_at(0, &[3u8; 2400]).unwrap_err();
        assert!(matches!(err, PageError::PageFull {}));
        assert_eq!(page.read_value_at(0).unwrap(), &[1u8; 1800][..]);
        assert_eq!(page.read_value_at(1).unwrap(), &[2u8; 1800][..]);
    }

    #[test]
    fn insert_compacts_instead_of_failing() {
        let mut page = make_page();
        page.insert_encoded(b"a", &[1u8; 1000]).unwrap();
        // Grow "a" repeatedly: each step leaves the previous value as garbage.
        for len in [1100, 1200] {
            page.overwrite_value_at(0, &vec![1u8; len]).unwrap();
        }
        assert!(garbage(&page) > 0);
        // Arena: 1000 + 1100 garbage, 1200 live. Live data (1200 + 2000)
        // fits; the garbage must not cause PageFull.
        page.insert_encoded(b"b", &[2u8; 2000]).unwrap();
        assert_eq!(page.read_value_at(1).unwrap(), &[2u8; 2000][..]);
    }

    #[test]
    fn split_leaves_no_garbage_on_the_left() {
        let mut page = make_page();
        for i in 0..8u8 {
            page.insert_encoded(&[b'k', i], &[i; 300]).unwrap();
        }
        let mut right = make_page();
        page.split_off_into(4, &mut right).unwrap();
        assert_eq!(garbage(&page), 0);
        assert_eq!(garbage(&right), 0);
        for i in 0..4usize {
            assert_eq!(page.read_value_at(i).unwrap(), &[i as u8; 300][..]);
            assert_eq!(right.read_value_at(i).unwrap(), &[i as u8 + 4; 300][..]);
        }
    }
}
