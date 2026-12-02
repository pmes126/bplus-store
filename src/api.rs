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

pub use crate::tree_spec::{KeyEncodingId, KeyLimits, TreeId};

use thiserror::Error;

/// Errors returned by the embedded API.
#[derive(Debug, Error)]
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
}

impl From<crate::database::DatabaseError> for ApiError {
    fn from(e: crate::database::DatabaseError) -> Self {
        match e {
            crate::database::DatabaseError::Poisoned(cause) => ApiError::Poisoned(cause),
            e => ApiError::Internal(e.to_string()),
        }
    }
}

impl From<crate::bplustree::tree::TreeError> for ApiError {
    fn from(e: crate::bplustree::tree::TreeError) -> Self {
        ApiError::Tree(e.to_string())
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
