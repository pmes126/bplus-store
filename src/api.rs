//! Public embedded API for the B+ tree key-value store.
//!
//! Surface:
//! - [`Db`]: opens/creates the database and hands out typed trees.
//! - [`Tree<K,V>`]: typed handle for `put`/`get`/`delete`/`range`.
//! - [`WriteTxn`]: batched write transaction with optimistic commit.
//! - [`RangeIter`]: concrete forward-range iterator, no boxing.
//!
//! The layering is purely synchronous. Async / gRPC transports should wrap this
//! core in a separate module, not be baked into the core trait surface.

pub mod db;

pub use crate::codec::kv::{DecodeError, KeyCodec, ValueCodec};
pub use db::{Db, RangeIter, Tree, WriteTxn};

pub use crate::bplustree::tree::{MAX_ENTRY_PAYLOAD, MAX_KEY_LEN, MIN_ORDER};
pub use crate::tree_spec::KeyEncodingId;

use thiserror::Error;

/// Errors returned by the embedded API.
///
/// Non-exhaustive: later releases may add variants, so a `match` on it needs a
/// wildcard arm.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ApiError {
    /// An I/O error from the operating system (e.g. permission denied, disk
    /// full), with its [`kind`](std::io::Error::kind) preserved.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// No tree has this name.
    #[error("tree {0:?} not found")]
    TreeNotFound(String),
    /// `create_tree` or `rename_tree` named a tree that already exists.
    #[error("tree {0:?} already exists")]
    TreeExists(String),
    /// The tree was created with a key type of another encoding.
    #[error("key type incompatible with tree encoding {expected}")]
    IncompatibleKeyType {
        /// Encoding the tree was created with.
        expected: KeyEncodingId,
    },
    /// Another process has the database open.
    #[error("database is locked by another process")]
    Locked,
    /// The database was written by an incompatible build: another format
    /// version or page size.
    #[error("incompatible database format: {0}")]
    IncompatibleFormat(String),
    /// On-disk data failed validation (bad magic, checksum mismatch, a page
    /// that cannot be decoded).
    #[error("database corruption: {0}")]
    Corruption(String),
    /// Stored bytes could not be decoded by the key's [`KeyCodec`] or the
    /// value's [`ValueCodec`]. Carries the codec's error.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// A bug: an internal invariant was violated.
    #[error("internal: {0}")]
    Internal(String),
    /// Write transaction exceeded its retry budget.
    #[error("transaction aborted after exhausting retries")]
    TxnAborted,
    /// The tree was dropped; handles to it no longer work.
    #[error("tree has been dropped")]
    TreeDropped,
    /// [`Db::close`](crate::api::Db::close) was called while other handles
    /// to the database were alive; it closes when the last one is dropped.
    #[error("database is still in use by other handles")]
    InUse,
    /// The database stopped after a fatal error: a failed `fdatasync`, or a
    /// call to [`Db::poison`](crate::api::Db::poison). Every operation on every
    /// handle fails with this until the database is reopened, which recovers
    /// the last durable state. Carries the original cause.
    #[error("database poisoned: {0}")]
    Poisoned(String),
    /// The key is longer than the tree accepts
    /// ([`MAX_KEY_LEN`](crate::api::MAX_KEY_LEN)); no write was made.
    #[error("key too large: {len} bytes exceeds max {max} bytes")]
    KeyTooLarge {
        /// Length of the rejected key in bytes.
        len: usize,
        /// Longest key accepted.
        max: usize,
    },
    /// Key and value together are larger than a page can hold
    /// ([`MAX_ENTRY_PAYLOAD`]); no write was
    /// made.
    #[error("entry too large: {len} bytes (key + value) exceeds max {max} bytes")]
    EntryTooLarge {
        /// Length of the key plus the value in bytes.
        len: usize,
        /// Largest entry accepted.
        max: usize,
    },
    /// `create_tree` was given an order below
    /// [`MIN_ORDER`](crate::api::MIN_ORDER).
    #[error("invalid tree order {order}: must be at least {min}")]
    InvalidOrder {
        /// The order requested.
        order: u64,
        /// Smallest order accepted.
        min: u64,
    },
}

impl From<crate::database::DatabaseError> for ApiError {
    fn from(e: crate::database::DatabaseError) -> Self {
        use crate::database::DatabaseError as E;
        match e {
            E::Io(e) => ApiError::Io(e),
            E::Storage(e) => e.into(),
            E::TreeNotFound(name) => ApiError::TreeNotFound(name),
            E::TreeExists(name) => ApiError::TreeExists(name),
            E::IncompatibleFormat(msg) => ApiError::IncompatibleFormat(msg),
            E::Locked => ApiError::Locked,
            E::Corruption(msg) => ApiError::Corruption(msg),
            E::Poisoned(cause) => ApiError::Poisoned(cause),
            E::InvalidOrder { order, min } => ApiError::InvalidOrder { order, min },
        }
    }
}

impl From<crate::bplustree::tree::TreeError> for ApiError {
    fn from(e: crate::bplustree::tree::TreeError) -> Self {
        use crate::bplustree::tree::TreeError as E;
        use crate::storage::metadata_manager::MetadataError;
        match e {
            E::KeyTooLarge { key_len, max_len } => ApiError::KeyTooLarge {
                len: key_len,
                max: max_len,
            },
            E::EntryTooLarge {
                key_len,
                val_len,
                max_len,
            } => ApiError::EntryTooLarge {
                len: key_len + val_len,
                max: max_len,
            },
            E::Storage(e) => e.into(),
            E::Commit(e) => e.into(),
            E::Metadata(MetadataError::Io(e)) => ApiError::Io(e),
            // A metadata page that fails its checksum or cannot be read as one.
            e @ E::Metadata(MetadataError::ChecksumMismatch | MetadataError::Corrupt(_)) => {
                ApiError::Corruption(e.to_string())
            }
            // A node page whose header or layout does not hold together.
            e @ E::NodeView(
                crate::bplustree::node_view::NodeViewError::UnknownKeyFormat(_)
                | crate::bplustree::node_view::NodeViewError::Page(
                    crate::page::PageError::CorruptedData { .. },
                ),
            ) => ApiError::Corruption(e.to_string()),
            e @ (E::BadInput(_) | E::Invariant(_) | E::NodeNotFound(_) | E::NodeView(_)) => {
                ApiError::Internal(e.to_string())
            }
        }
    }
}

impl From<crate::bplustree::tree::CommitError> for ApiError {
    fn from(e: crate::bplustree::tree::CommitError) -> Self {
        match e {
            crate::bplustree::tree::CommitError::Storage(e) => e.into(),
            e => ApiError::Internal(e.to_string()),
        }
    }
}

impl From<crate::storage::StorageError> for ApiError {
    fn from(e: crate::storage::StorageError) -> Self {
        use crate::codec::CodecError as C;
        use crate::storage::StorageError as S;
        match e {
            S::Io(e) | S::Codec(C::Io { source: e }) => ApiError::Io(e),
            // A page read from disk that does not decode as a node: damage,
            // not a bug (encoding failures stay `Internal`).
            e @ S::Codec(C::DecodeFailure { .. } | C::Truncated {} | C::FromSliceError { .. }) => {
                ApiError::Corruption(e.to_string())
            }
            e => ApiError::Internal(e.to_string()),
        }
    }
}
