//! What identifies a tree and specifies its keys: the tree id, the key
//! encoding, and the key length limits. Shared by every layer.
//!
//! They live here, below every other module, so that lower layers (storage
//! format, catalog, manifest, tree engine) do not depend on the public `api`
//! module. Several are part of the on-disk format: `KeyEncodingId` and
//! `KeyLimits` are written to the manifest. The `api` module re-exports them
//! for users.

use std::{fmt, str::FromStr};

/// Wire encoding used to compare and serialize keys in a B+ tree.
#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyEncodingId {
    /// Big-endian unsigned 64-bit integer.
    BeU64 = 0,
    /// Big-endian signed 64-bit integer (sign-bit flip for order preservation).
    BeI64 = 1,
    /// UTF-8 string bytes.
    Utf8 = 2,
    /// Opaque raw byte slice with lexicographic ordering.
    RawBytes = 3,
}

impl fmt::Display for KeyEncodingId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            KeyEncodingId::BeU64 => "be_u64",
            KeyEncodingId::BeI64 => "be_i64",
            KeyEncodingId::Utf8 => "utf8",
            KeyEncodingId::RawBytes => "raw",
        })
    }
}

impl FromStr for KeyEncodingId {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "be_u64" => Ok(Self::BeU64),
            "be_i64" => Ok(Self::BeI64),
            "utf8" => Ok(Self::Utf8),
            "raw" => Ok(Self::RawBytes),
            other => Err(format!("unknown key encoding: {other}")),
        }
    }
}

impl TryFrom<u64> for KeyEncodingId {
    type Error = String;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::BeU64),
            1 => Ok(Self::BeI64),
            2 => Ok(Self::Utf8),
            3 => Ok(Self::RawBytes),
            other => Err(format!("unknown key encoding id: {other}")),
        }
    }
}

/// Stable numeric identifier for a logical B+ tree within the database.
pub type TreeId = u64;

/// Inclusive lower and upper bounds on key byte lengths for a tree.
#[derive(Clone, Copy, Debug)]
pub struct KeyLimits {
    /// Minimum key length in bytes.
    pub min_len: u32,
    /// Maximum key length in bytes.
    pub max_len: u32,
}
