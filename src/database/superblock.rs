//! Superblock and freelist snapshot helpers for the page store.

use crate::database::DatabaseError;
use crate::layout::PAGE_SIZE;
use std::io::{self, Write};
use std::path::Path;
use zerocopy::{AsBytes, FromBytes, FromZeroes};

/// Magic number identifying a superblock. Stored little-endian, so the first
/// four bytes of `data.db` read "SUPR".
pub const SUPERBLOCK_MAGIC: u32 = u32::from_le_bytes(*b"SUPR");
/// Current on-disk format version. Bumped on breaking layout changes.
pub const SUPERBLOCK_VERSION: u32 = 2;
const SUPERBLOCK_SIZE: usize = std::mem::size_of::<Superblock>();

/// `compat_flags` bits this build understands. None are defined yet.
pub const KNOWN_COMPAT_FLAGS: u64 = 0;
/// `incompat_flags` bits this build understands. None are defined yet.
pub const KNOWN_INCOMPAT_FLAGS: u64 = 0;

/// Magic number for a freelist snapshot file. Stored little-endian, so the
/// first four bytes of `freelist.snapshot` read "FLS1".
pub const FREELIST_SNAPSHOT_MAGIC: u32 = u32::from_le_bytes(*b"FLS1");
/// Version of the freelist snapshot format. Version 2 added the CRC-32C.
pub const FREELIST_SNAPSHOT_VERSION: u16 = 2;
/// Size in bytes of a [`FreeListSnapshotHeader`].
pub const FREELIST_SNAPSHOT_HEADER_SIZE: usize = std::mem::size_of::<FreeListSnapshotHeader>();
/// Byte offset of the `crc` field in the snapshot header. The checksum covers
/// the header bytes before it plus every page-id byte after the header.
const SNAPSHOT_CRC_OFFSET: usize = std::mem::offset_of!(FreeListSnapshotHeader, crc);
// The offset is part of the on-disk format; fail the build if a layout change moves it.
const _: () = assert!(SNAPSHOT_CRC_OFFSET == 20);

/// Computes the snapshot checksum over the header prefix and the page-id bytes.
fn snapshot_crc(header_prefix: &[u8], id_bytes: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(header_prefix), id_bytes)
}

/// Writes the freelist snapshot: a header followed by `ids` as little-endian
/// `u64`s, protected by a CRC-32C.
/// The snapshot is a hint for a fast open after a clean shutdown, not a
/// durable record: a missing, torn, or stale snapshot is detected on open and
/// the freelist is rebuilt from the trees instead.
pub fn write_freepages_snapshot(path: &Path, next_pid: u64, ids: &[u64]) -> io::Result<()> {
    let count = u32::try_from(ids.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "freelist too large for snapshot",
        )
    })?;
    let mut hdr = FreeListSnapshotHeader {
        magic: FREELIST_SNAPSHOT_MAGIC,
        version: FREELIST_SNAPSHOT_VERSION,
        _pad: 0,
        next_page_id: next_pid,
        count,
        crc: 0,
    };
    let mut id_bytes = Vec::with_capacity(ids.len() * 8);
    for &pid in ids {
        id_bytes.extend_from_slice(&pid.to_le_bytes());
    }
    hdr.crc = snapshot_crc(&hdr.as_bytes()[..SNAPSHOT_CRC_OFFSET], &id_bytes);

    let mut buf = Vec::with_capacity(FREELIST_SNAPSHOT_HEADER_SIZE + id_bytes.len());
    buf.extend_from_slice(hdr.as_bytes());
    buf.extend_from_slice(&id_bytes);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    f.write_all(&buf)
}

/// Reads and verifies a freelist snapshot, returning
/// `(next_page_id, freed_page_ids)`.
///
/// Fails with [`io::ErrorKind::InvalidData`] unless the magic and version
/// match, the file length is exactly the header plus `count` page ids, and the
/// CRC-32C matches.
pub fn read_freepages_snapshot(path: &Path) -> io::Result<(u64, Vec<u64>)> {
    let bytes = std::fs::read(path)?;
    let invalid = |msg: &str| io::Error::new(io::ErrorKind::InvalidData, msg.to_string());
    if bytes.len() < FREELIST_SNAPSHOT_HEADER_SIZE {
        return Err(invalid("freelist snapshot shorter than its header"));
    }
    let (hdr_bytes, id_bytes) = bytes.split_at(FREELIST_SNAPSHOT_HEADER_SIZE);
    let hdr =
        FreeListSnapshotHeader::from_bytes(hdr_bytes.try_into().expect("split at header size"))?;
    hdr.validate()?;
    if id_bytes.len() as u64 != u64::from(hdr.count) * 8 {
        return Err(invalid(
            "freelist snapshot length does not match its page count",
        ));
    }
    if snapshot_crc(&hdr_bytes[..SNAPSHOT_CRC_OFFSET], id_bytes) != hdr.crc {
        return Err(invalid("freelist snapshot checksum mismatch"));
    }
    let ids = id_bytes
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().expect("chunk of 8")))
        .collect();
    Ok((hdr.next_page_id, ids))
}

/// Fixed-location page that stores critical page-store metadata.
#[repr(C)]
#[derive(AsBytes, FromBytes, FromZeroes, Debug, Clone, Copy)]
pub struct Superblock {
    /// Magic identifier for the superblock format.
    pub magic: u32,
    /// Format version number.
    pub version: u32,
    /// Reserved: written as 1, not read.
    pub gen_id: u64,
    /// Page size used by this store.
    pub page_size: u64,
    /// Format features an older build may ignore: an unknown bit does not
    /// stop the open.
    pub compat_flags: u64,
    /// Format features a build must understand to open the database: an
    /// unknown bit fails the open with `IncompatibleFormat`. A bit is set only
    /// once the database uses its feature, and a bit's meaning is never
    /// reused.
    pub incompat_flags: u64,
    /// CRC-32C over the superblock fields.
    pub crc32c: u32,
    pub _pad: u32,
}

/// Header of a freelist snapshot page.
#[repr(C)]
#[derive(AsBytes, FromBytes, FromZeroes, Debug, Clone, Copy)]
pub struct FreeListSnapshotHeader {
    /// Magic number ("FLS1").
    pub magic: u32,
    /// Snapshot format version.
    pub version: u16,
    pub _pad: u16,
    /// Next page ID at snapshot time.
    pub next_page_id: u64,
    /// Number of freed page IDs recorded in this snapshot.
    pub count: u32,
    /// CRC-32C over the header bytes before this field and all page-id bytes.
    pub crc: u32,
}

/// Byte offset where the `crc32c` field begins in the superblock.
const SUPERBLOCK_CRC_OFFSET: usize = std::mem::offset_of!(Superblock, crc32c);
// The offset is part of the on-disk format; fail the build if a layout change moves it.
const _: () = assert!(SUPERBLOCK_CRC_OFFSET == 40);

impl Superblock {
    /// Interprets a fixed-size buffer as a [`Superblock`] reference.
    pub fn from_bytes(buf: &[u8; SUPERBLOCK_SIZE]) -> Result<&Self, std::io::Error> {
        Superblock::ref_from(buf).ok_or(io::Error::new(
            io::ErrorKind::InvalidData,
            "Failed to decode Superblock",
        ))
    }

    /// Computes the CRC-32C over the superblock fields that precede the
    /// checksum slot.
    pub fn compute_crc(&self) -> u32 {
        let bytes = self.as_bytes();
        crc32c::crc32c(&bytes[..SUPERBLOCK_CRC_OFFSET])
    }

    /// Returns a copy of this superblock with the `crc32c` field set to the
    /// correct checksum.
    pub fn with_crc(mut self) -> Self {
        self.crc32c = self.compute_crc();
        self
    }

    /// Validates the magic number, version, CRC-32C, page size, and
    /// incompatible feature flags of this superblock.
    pub fn validate(&self) -> Result<(), DatabaseError> {
        if self.magic != SUPERBLOCK_MAGIC {
            return Err(DatabaseError::Corruption(
                "invalid superblock magic: not a bplus_store database, or damaged".into(),
            ));
        }
        if self.version != SUPERBLOCK_VERSION {
            return Err(DatabaseError::IncompatibleFormat(format!(
                "format version {}; this build supports {SUPERBLOCK_VERSION}",
                self.version
            )));
        }
        let expected = self.compute_crc();
        if self.crc32c != expected {
            return Err(DatabaseError::Corruption(format!(
                "superblock CRC mismatch: stored {:#010x}, computed {:#010x}",
                self.crc32c, expected
            )));
        }
        // After the CRC check, so a damaged field reports as corruption. Pages
        // are read with this build's size; a database made with another size
        // would be misread page by page.
        if self.page_size != PAGE_SIZE as u64 {
            return Err(DatabaseError::IncompatibleFormat(format!(
                "database page size is {} bytes; this build supports {PAGE_SIZE}",
                self.page_size
            )));
        }
        let unknown = self.incompat_flags & !KNOWN_INCOMPAT_FLAGS;
        if unknown != 0 {
            return Err(DatabaseError::IncompatibleFormat(format!(
                "database uses format features this build does not support: {unknown:#x}"
            )));
        }
        Ok(())
    }
}

impl FreeListSnapshotHeader {
    /// Interprets a fixed-size buffer as a [`FreeListSnapshotHeader`] reference.
    pub fn from_bytes(buf: &[u8; FREELIST_SNAPSHOT_HEADER_SIZE]) -> Result<&Self, std::io::Error> {
        FreeListSnapshotHeader::ref_from(buf).ok_or(io::Error::new(
            io::ErrorKind::InvalidData,
            "Failed to decode FreeListSnapshotHeader",
        ))
    }

    /// Validates the magic number and version of this freelist snapshot header.
    pub fn validate(&self) -> Result<(), std::io::Error> {
        if self.magic != FREELIST_SNAPSHOT_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Snapshot header magic",
            ));
        }
        if self.version != FREELIST_SNAPSHOT_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Unsupported freelist snapshot version",
            ));
        }
        Ok(())
    }
}
