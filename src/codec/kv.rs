//! Self-encoding key/value traits for the embedded API.
//!
//! Encoded keys **must** preserve lexicographic byte ordering so that scans and
//! range queries work correctly. [`KeyCodec::ENCODING`] documents which wire
//! encoding the implementation produces so a [`crate::api::Tree`] can pin the
//! relationship at construction time.
//!
//! Implementations delegate to the buffer-oriented codecs in
//! [`super::bincodec`] so that encoding logic lives in one place.

use crate::codec::bincodec::{BeU64, RawBuf, Utf8};
use crate::codec::{KeyCodec as BufKeyCodec, ValueCodec as BufValueCodec};
use crate::tree_spec::KeyEncodingId;
use std::error::Error;
use std::fmt;

/// Error returned by [`KeyCodec::decode`] and [`ValueCodec::decode`]: the
/// stored bytes are not a valid encoding of the type.
///
/// Wraps the codec's own error, which callers can recover with
/// [`get_ref`](Self::get_ref) and `downcast_ref`, like [`std::io::Error`].
/// Reaches API callers as [`ApiError::Decode`](crate::api::ApiError::Decode).
///
/// Transparent: it displays as `decode: ` and the wrapped error's message,
/// and its [`source`](Error::source) is the wrapped error's source, so a
/// reporter walking the chain prints each message once.
pub struct DecodeError(Box<dyn Error + Send + Sync + 'static>);

impl DecodeError {
    /// Wraps a codec's error, or a message (`&str` or `String`).
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync + 'static>>) -> Self {
        Self(error.into())
    }

    /// Returns the wrapped error.
    #[must_use]
    pub fn get_ref(&self) -> &(dyn Error + Send + Sync + 'static) {
        &*self.0
    }

    /// Returns the wrapped error, consuming `self`.
    #[must_use]
    pub fn into_inner(self) -> Box<dyn Error + Send + Sync + 'static> {
        self.0
    }
}

impl fmt::Debug for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("DecodeError").field(&self.0).finish()
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "decode: {}", self.0)
    }
}

impl Error for DecodeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

/// Keeps [`KeyCodec`] implementable only inside this crate.
mod sealed {
    pub trait Sealed {}
    impl Sealed for u64 {}
    impl Sealed for i64 {}
    impl Sealed for String {}
    impl Sealed for Vec<u8> {}
}

/// Encode/decode a typed key as order-preserving bytes.
///
/// Implemented for `u64`, `i64`, `String`, and `Vec<u8>`, and sealed: it
/// cannot be implemented outside this crate. Scans compare encoded keys as
/// bytes, so an encoding must preserve the type's order, which is easy to get
/// wrong; and each encoding has its own [`KeyEncodingId`], recorded with the
/// tree, which `open_tree` checks. For other key types, encode them to an
/// order-preserving `Vec<u8>` yourself.
///
/// ```compile_fail
/// use bplus_store::api::{DecodeError, KeyCodec, KeyEncodingId};
///
/// struct MyKey(u32);
/// impl KeyCodec for MyKey {
///     const ENCODING: KeyEncodingId = KeyEncodingId::RawBytes;
///     fn encode(&self) -> Vec<u8> {
///         self.0.to_be_bytes().to_vec()
///     }
///     fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
///         Ok(MyKey(u32::from_be_bytes(bytes.try_into().map_err(DecodeError::new)?)))
///     }
/// }
/// ```
pub trait KeyCodec: Sized + sealed::Sealed {
    /// The wire encoding produced by this codec.
    const ENCODING: KeyEncodingId;

    /// Encode a key into its on-disk representation.
    fn encode(&self) -> Vec<u8>;

    /// Decode a key from its on-disk representation.
    ///
    /// # Errors
    ///
    /// [`DecodeError`] if `bytes` is not a valid encoding of `Self`.
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError>;
}

/// Encode/decode a typed value as opaque bytes.
///
/// `encode` cannot fail. If serializing your type can (a validating
/// `Serialize` impl, a codec that encrypts), serialize it before the write
/// and store the bytes in a `Tree<K, Vec<u8>>`, handling the error yourself.
pub trait ValueCodec: Sized {
    /// Encode a value into bytes. Must not fail; see the trait docs.
    fn encode(&self) -> Vec<u8>;

    /// Decode a value from bytes.
    ///
    /// # Errors
    ///
    /// [`DecodeError`] if `bytes` is not a valid encoding of `Self`.
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError>;
}

// ---------------------------------------------------------------------------
// Helper: buffer-encode via an existing BufKeyCodec / BufValueCodec impl
// ---------------------------------------------------------------------------

fn buf_encode_key<K, C: BufKeyCodec<K>>(key: &K) -> Vec<u8> {
    let len = C::encoded_len(key);
    let mut buf = vec![0u8; len];
    C::encode_key(key, &mut buf).expect("encode into correctly-sized buffer");
    buf
}

fn buf_decode_key<K, C: BufKeyCodec<K>>(bytes: &[u8]) -> Result<K, DecodeError> {
    C::decode_key(bytes).map_err(DecodeError::new)
}

fn buf_encode_value<V, C: BufValueCodec<V>>(value: &V) -> Vec<u8> {
    let len = C::encoded_len(value);
    let mut buf = vec![0u8; len];
    C::encode_value(value, &mut buf).expect("encode into correctly-sized buffer");
    buf
}

fn buf_decode_value<V, C: BufValueCodec<V>>(bytes: &[u8]) -> Result<V, DecodeError> {
    C::decode_value(bytes).map_err(DecodeError::new)
}

// ---------------------------------------------------------------------------
// Built-in KeyCodec impls — delegate to the buffer-level codecs
// ---------------------------------------------------------------------------

impl KeyCodec for u64 {
    const ENCODING: KeyEncodingId = KeyEncodingId::BeU64;
    fn encode(&self) -> Vec<u8> {
        buf_encode_key::<Self, BeU64>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_key::<Self, BeU64>(bytes)
    }
}

impl KeyCodec for i64 {
    const ENCODING: KeyEncodingId = KeyEncodingId::BeI64;
    fn encode(&self) -> Vec<u8> {
        buf_encode_key::<Self, BeU64>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_key::<Self, BeU64>(bytes)
    }
}

impl KeyCodec for String {
    const ENCODING: KeyEncodingId = KeyEncodingId::Utf8;
    fn encode(&self) -> Vec<u8> {
        buf_encode_key::<Self, Utf8>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_key::<Self, Utf8>(bytes)
    }
}

impl KeyCodec for Vec<u8> {
    const ENCODING: KeyEncodingId = KeyEncodingId::RawBytes;
    fn encode(&self) -> Vec<u8> {
        buf_encode_key::<Self, RawBuf>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_key::<Self, RawBuf>(bytes)
    }
}

// ---------------------------------------------------------------------------
// Built-in ValueCodec impls — delegate to the buffer-level codecs
// ---------------------------------------------------------------------------

impl ValueCodec for Vec<u8> {
    fn encode(&self) -> Vec<u8> {
        buf_encode_value::<Self, RawBuf>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_value::<Self, RawBuf>(bytes)
    }
}

impl ValueCodec for String {
    fn encode(&self) -> Vec<u8> {
        buf_encode_value::<Self, Utf8>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_value::<Self, Utf8>(bytes)
    }
}

impl ValueCodec for u64 {
    fn encode(&self) -> Vec<u8> {
        buf_encode_value::<Self, BeU64>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_value::<Self, BeU64>(bytes)
    }
}

impl ValueCodec for i64 {
    fn encode(&self) -> Vec<u8> {
        buf_encode_value::<Self, BeU64>(self)
    }
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        buf_decode_value::<Self, BeU64>(bytes)
    }
}
