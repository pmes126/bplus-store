//! Append-only writer for the manifest log.

use crate::database::manifest::ManifestRec;
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    path::Path,
};

/// Appends [`ManifestRec`] entries to the manifest log file, assigning monotonic sequence numbers.
pub struct ManifestWriter {
    file: File,
    /// Next sequence number to assign.
    pub seq: u64,
    /// Makes every later `fsync` fail; for testing only.
    #[cfg(any(test, feature = "testing"))]
    fail_fsync: bool,
}

impl ManifestWriter {
    /// Opens or creates the manifest log at `path`, resuming sequence numbering from `start_seq`.
    pub fn open(path: &Path, start_seq: u64) -> io::Result<Self> {
        let f = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        // Optional: scan tail to detect last good seq; otherwise trust start_seq from replay.
        Ok(Self {
            file: f,
            seq: start_seq,
            #[cfg(any(test, feature = "testing"))]
            fail_fsync: false,
        })
    }

    /// Assigns the next sequence number to `rec`, encodes it with a trailing
    /// CRC-32C, and appends it to the log.
    ///
    /// On-disk layout per record: `[tag + len + payload][crc32c]`.
    /// The CRC covers every byte before it (tag, length prefix, and payload).
    ///
    /// Returns the sequence number assigned to the record.
    pub fn append(&mut self, mut rec: ManifestRec) -> io::Result<u64> {
        self.seq += 1;
        set_seq(&mut rec, self.seq);

        let mut buf = Vec::new();
        rec.encode(&mut buf)?;
        let crc = crc32c::crc32c(&buf);
        self.file.write_all(&buf)?;
        self.file.write_all(&crc.to_le_bytes())?;
        self.file.flush()?;
        Ok(self.seq)
    }

    /// Flushes and syncs the manifest file to durable storage.
    pub fn fsync(&self) -> io::Result<()> {
        #[cfg(any(test, feature = "testing"))]
        if self.fail_fsync {
            return Err(io::Error::other("injected manifest fsync failure"));
        }
        self.file.sync_all()
    }

    /// Makes every later [`fsync`](Self::fsync) fail; for testing only.
    #[cfg(any(test, feature = "testing"))]
    pub fn inject_fsync_failure(&mut self) {
        self.fail_fsync = true;
    }
}

/// Sets the sequence number field on any [`ManifestRec`] variant.
fn set_seq(rec: &mut ManifestRec, seq: u64) {
    match rec {
        ManifestRec::CreateTree { seq: s, .. } => *s = seq,
        ManifestRec::RenameTree { seq: s, .. } => *s = seq,
        ManifestRec::DeleteTree { seq: s, .. } => *s = seq,
    }
}
