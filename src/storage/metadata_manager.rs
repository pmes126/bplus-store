//! Utilities for reading and writing double-buffered B+ tree metadata pages.

use thiserror::Error;
use zerocopy::AsBytes;

use crate::database::metadata::{
    Metadata, MetadataPage, calculate_checksum, new_metadata_page_with_object,
};
use crate::layout::PAGE_SIZE;
use crate::storage::PageStorage;

/// Errors that can occur when reading or writing a metadata page.
#[derive(Debug, Error)]
pub enum MetadataError {
    /// An underlying I/O error from the page backend.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The stored checksum does not match the computed checksum.
    #[error("metadata checksum mismatch")]
    ChecksumMismatch,
    /// The raw page bytes could not be interpreted as a metadata page.
    #[error("corrupt metadata page: {0}")]
    Corrupt(String),
}

/// Reads, writes, and commits double-buffered tree metadata pages.
pub struct MetadataManager;

/// Result of [`MetadataManager::equalize_slots`].
pub struct Equalized {
    /// The newest valid record, now in both slots.
    pub meta: Metadata,
    /// A slot was written (the caller must flush).
    pub written: bool,
    /// The other slot failed its checks (the error), and was rewritten.
    pub repaired: Option<String>,
}

impl MetadataManager {
    /// Reads the metadata page at `slot`, validates its checksum, and returns it.
    pub(crate) fn read_metadata<S: PageStorage>(
        storage: &S,
        slot: u64,
    ) -> Result<MetadataPage, MetadataError> {
        let mut buf = [0u8; PAGE_SIZE];
        storage.read_page(slot, &mut buf)?;

        let metadata =
            MetadataPage::from_bytes(&buf).map_err(|e| MetadataError::Corrupt(e.to_string()))?;

        let checksum = metadata.data.checksum;
        let calculated_checksum = calculate_checksum(metadata);
        if checksum != calculated_checksum {
            return Err(MetadataError::ChecksumMismatch);
        }
        Ok(*metadata)
    }

    /// Calculates the checksum and writes the metadata page to `slot`.
    pub fn write_metadata<S: PageStorage>(
        storage: &S,
        slot: u64,
        meta: &mut MetadataPage,
    ) -> Result<(), MetadataError> {
        let checksum = calculate_checksum(meta);
        meta.data.checksum = checksum;
        let buf = meta.as_bytes();
        storage.write_page_at_offset(slot, buf)?;
        Ok(())
    }

    /// Reads both metadata slots and returns the one with the higher transaction ID.
    pub fn read_active_meta<S: PageStorage>(
        storage: &S,
        meta_a: u64,
        meta_b: u64,
    ) -> Result<Metadata, MetadataError> {
        Ok(Self::read_active_meta_and_slot(storage, meta_a, meta_b)?.0)
    }

    /// Like [`read_active_meta`](Self::read_active_meta), also returning the
    /// slot the record was read from. On a tie slot A is active.
    ///
    /// If one slot fails its checks, the other is used: a tree holds the pages
    /// its last commits replaced until neither slot can point at them, so
    /// either valid record names an intact tree. Fails only if both fail.
    pub fn read_active_meta_and_slot<S: PageStorage>(
        storage: &S,
        meta_a: u64,
        meta_b: u64,
    ) -> Result<(Metadata, u64), MetadataError> {
        match (
            Self::read_metadata(storage, meta_a),
            Self::read_metadata(storage, meta_b),
        ) {
            (Ok(a), Ok(b)) if a.data.txn_id >= b.data.txn_id => Ok((a.data, meta_a)),
            (_, Ok(b)) => Ok((b.data, meta_b)),
            (Ok(a), Err(_)) => Ok((a.data, meta_a)),
            (Err(e), Err(_)) => Err(e),
        }
    }

    /// Makes both slots hold the newest valid record, rewriting the other slot
    /// if it differs or fails its checks; the caller must flush. Fails if both
    /// slots fail.
    pub fn equalize_slots<S: PageStorage>(
        storage: &S,
        meta_a: u64,
        meta_b: u64,
    ) -> Result<Equalized, MetadataError> {
        let a = Self::read_metadata(storage, meta_a);
        let b = Self::read_metadata(storage, meta_b);
        let (newest, other_slot) = match (&a, &b) {
            (Ok(a), Ok(b)) if a.data.txn_id >= b.data.txn_id => (a.data, meta_b),
            (_, Ok(b)) => (b.data, meta_a),
            (Ok(a), Err(_)) => (a.data, meta_b),
            (Err(_), Err(_)) => return Err(a.err().unwrap()),
        };
        let other = if other_slot == meta_a { &a } else { &b };
        let repaired = other.as_ref().err().map(ToString::to_string);
        if other
            .as_ref()
            .is_ok_and(|o| o.data.as_bytes() == newest.as_bytes())
        {
            return Ok(Equalized {
                meta: newest,
                written: false,
                repaired,
            });
        }
        Self::commit_metadata_with_object(storage, other_slot, &newest)?;
        Ok(Equalized {
            meta: newest,
            written: true,
            repaired,
        })
    }

    /// Writes a pre-built [`Metadata`] object to `slot`, calculating its checksum first.
    pub fn commit_metadata_with_object<S: PageStorage>(
        storage: &S,
        slot: u64,
        metadata: &Metadata,
    ) -> Result<(), MetadataError> {
        let mut metadata_page = new_metadata_page_with_object(metadata);
        Self::write_metadata(storage, slot, &mut metadata_page)
    }
}
