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

pub use crate::codec::kv::{KeyCodec, ValueCodec};
pub use db::{Db, RangeIter, Tree, WriteTxn};

pub use crate::bplustree::tree::{MAX_KEY_LEN, MIN_ORDER};
pub use crate::tree_spec::{KeyEncodingId, TreeId};

use thiserror::Error;

/// Errors returned by the embedded API.
///
/// Non-exhaustive: later releases may add variants, so a `match` on it needs a
/// wildcard arm.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ApiError {
    /// I/O error from the storage backend.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Error from the B+ tree core (invariant violation, key not found, etc.).
    #[error("tree: {0}")]
    Tree(String),
    /// Error during commit (CAS conflict, metadata write failure, etc.).
    #[error("commit: {0}")]
    Commit(String),
    /// Error from the storage layer (page I/O, codec, etc.).
    #[error("storage: {0}")]
    Storage(String),
    /// The provided key type is incompatible with the tree's pinned encoding.
    #[error("key type incompatible with tree encoding {expected}")]
    IncompatibleKeyType {
        /// Encoding the tree was created with.
        expected: KeyEncodingId,
    },
    /// A value could not be decoded against its [`ValueCodec`].
    #[error("decode: {0}")]
    Decode(String),
    /// An internal invariant was violated.
    #[error("internal: {0}")]
    Internal(String),
    /// Scan range has end before start in key order.
    #[error("range request requires end >= start in key order")]
    BadRangeBounds,
    /// Write transaction exceeded its retry budget.
    #[error("transaction aborted after exhausting retries")]
    TxnAborted,
    /// `create_tree` or `rename_tree` named a tree that already exists.
    #[error("tree {0:?} already exists")]
    TreeExists(String),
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
        match e {
            crate::database::DatabaseError::Poisoned(cause) => ApiError::Poisoned(cause),
            crate::database::DatabaseError::TreeExists(name) => ApiError::TreeExists(name),
            crate::database::DatabaseError::InvalidOrder { order, min } => {
                ApiError::InvalidOrder { order, min }
            }
            e => ApiError::Internal(e.to_string()),
        }
    }
}

impl From<crate::bplustree::tree::TreeError> for ApiError {
    fn from(e: crate::bplustree::tree::TreeError) -> Self {
        match e {
            crate::bplustree::tree::TreeError::KeyTooLarge { key_len, max_len } => {
                ApiError::KeyTooLarge {
                    len: key_len,
                    max: max_len,
                }
            }
            e => ApiError::Tree(e.to_string()),
        }
    }
}

impl From<crate::bplustree::tree::CommitError> for ApiError {
    fn from(e: crate::bplustree::tree::CommitError) -> Self {
        ApiError::Commit(e.to_string())
    }
}

impl From<crate::storage::StorageError> for ApiError {
    fn from(e: crate::storage::StorageError) -> Self {
        ApiError::Storage(e.to_string())
    }
}
