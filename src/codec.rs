//! Codec traits and error types for encoding and decoding keys, values, and nodes.

pub mod bincodec;
pub mod kv;

use thiserror::Error;

/// Encodes and decodes keys to and from their binary storage representation.
pub trait KeyCodec<K> {
    /// Append an order-preserving encoding of `key` to `out`.
    fn encode_key(key: &K, out: &mut [u8]) -> Result<usize, CodecError>;
    /// Decode from the exact encoded key bytes.
    fn decode_key(bytes: &[u8]) -> Result<K, CodecError>;
    /// Return the length of the encoded key.
    fn encoded_len(key: &K) -> usize;
}

/// Encodes and decodes values to and from their binary storage representation.
pub trait ValueCodec<V> {
    fn encode_value(value: &V, out: &mut [u8]) -> Result<usize, CodecError>;
    fn decode_value(bytes: &[u8]) -> Result<V, CodecError>;
    fn encoded_len(value: &V) -> usize;
}

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("Error decoding value: {msg}")]
    DecodeFailure { msg: String },
    #[error("Error encoding value: {msg}")]
    EncodeFailure { msg: String },
    #[error("Error converting from byte slice: {source}")]
    FromSliceError {
        #[from]
        source: std::array::TryFromSliceError,
    },
    #[error("Truncated slice")]
    Truncated {},
    #[error("IO error: {source}")]
    Io {
        #[from]
        source: std::io::Error,
    },
}
