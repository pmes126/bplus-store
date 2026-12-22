//! Buffer-level codecs: the byte encodings of the key and value types
//! (big-endian integers, UTF-8, raw bytes), and the page codec between a
//! 4 KB page and a [`NodeView`].

use crate::bplustree::NodeView;
use crate::codec::{CodecError, KeyCodec, ValueCodec};
use crate::layout::PAGE_SIZE;
use crate::page::INTERNAL_NODE_TAG;
use crate::page::InternalPage;
use crate::page::LEAF_NODE_TAG;
use crate::page::LeafPage;

pub struct BeU64;
pub struct Utf8;
pub struct RawBuf;

impl KeyCodec<u64> for BeU64 {
    fn encode_key(key: &u64, out: &mut [u8]) -> Result<usize, CodecError> {
        let size = std::mem::size_of::<u64>();
        out[..size].copy_from_slice(&key.to_be_bytes());
        Ok(size)
    }

    fn decode_key(buf: &[u8]) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(
            buf.try_into()
                .map_err(|e| CodecError::FromSliceError { source: e })?,
        ))
    }

    #[inline]
    fn encoded_len(_key: &u64) -> usize {
        std::mem::size_of::<u64>()
    }
}

impl ValueCodec<u64> for BeU64 {
    fn encode_value(v: &u64, out: &mut [u8]) -> Result<usize, CodecError> {
        let size = std::mem::size_of::<u64>();
        out[..size].copy_from_slice(&v.to_be_bytes());
        Ok(size)
    }

    fn decode_value(buf: &[u8]) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(
            buf.try_into()
                .map_err(|e| CodecError::FromSliceError { source: e })?,
        ))
    }

    #[inline]
    fn encoded_len(_value: &u64) -> usize {
        std::mem::size_of::<u64>()
    }
}

impl KeyCodec<i64> for BeU64 {
    /// XOR the sign bit so negative values sort before positives in byte order.
    fn encode_key(key: &i64, out: &mut [u8]) -> Result<usize, CodecError> {
        let size = std::mem::size_of::<i64>();
        let t = u64::from_ne_bytes(key.to_ne_bytes()) ^ 0x8000_0000_0000_0000u64;
        out[..size].copy_from_slice(&t.to_be_bytes());
        Ok(size)
    }

    /// Reverse the sign bit XOR to recover the original i64.
    fn decode_key(buf: &[u8]) -> Result<i64, CodecError> {
        let u = u64::from_be_bytes(
            buf.try_into()
                .map_err(|e| CodecError::FromSliceError { source: e })?,
        );
        Ok(i64::from_ne_bytes(
            (u ^ 0x8000_0000_0000_0000u64).to_ne_bytes(),
        ))
    }

    #[inline]
    fn encoded_len(_key: &i64) -> usize {
        std::mem::size_of::<i64>()
    }
}

impl ValueCodec<i64> for BeU64 {
    /// XOR the sign bit so negative values sort before positives in byte order.
    fn encode_value(v: &i64, out: &mut [u8]) -> Result<usize, CodecError> {
        let size = std::mem::size_of::<i64>();
        let t = u64::from_ne_bytes(v.to_ne_bytes()) ^ 0x8000_0000_0000_0000u64;
        out[..size].copy_from_slice(&t.to_be_bytes());
        Ok(size)
    }

    /// Reverse the sign bit XOR to recover the original i64.
    fn decode_value(buf: &[u8]) -> Result<i64, CodecError> {
        let u = u64::from_be_bytes(
            buf.try_into()
                .map_err(|e| CodecError::FromSliceError { source: e })?,
        );
        Ok(i64::from_ne_bytes(
            (u ^ 0x8000_0000_0000_0000u64).to_ne_bytes(),
        ))
    }

    #[inline]
    fn encoded_len(_value: &i64) -> usize {
        std::mem::size_of::<i64>()
    }
}

impl KeyCodec<String> for Utf8 {
    /// UTF-8 byte ordering naturally preserves codepoint (lexicographic) ordering.
    #[inline]
    fn encode_key(key: &String, buf: &mut [u8]) -> Result<usize, CodecError> {
        let size = key.len();
        buf[..size].copy_from_slice(key.as_bytes());
        Ok(size)
    }

    // We need to copy the bytes to a Vec to ensure they are owned
    #[inline]
    fn decode_key(buf: &[u8]) -> Result<String, CodecError> {
        String::from_utf8(buf.to_vec())
            .map_err(|e| CodecError::DecodeFailure { msg: e.to_string() })
    }

    #[inline]
    fn encoded_len(k: &String) -> usize {
        k.len()
    }
}

impl ValueCodec<String> for Utf8 {
    /// UTF-8 byte ordering naturally preserves codepoint (lexicographic) ordering.
    fn encode_value(v: &String, buf: &mut [u8]) -> Result<usize, CodecError> {
        let size = v.len();
        buf[..size].copy_from_slice(v.as_bytes());
        Ok(size)
    }

    fn decode_value(buf: &[u8]) -> Result<String, CodecError> {
        String::from_utf8(buf.to_vec())
            .map_err(|e| CodecError::DecodeFailure { msg: e.to_string() })
    }

    #[inline]
    fn encoded_len(v: &String) -> usize {
        v.len()
    }
}

impl KeyCodec<Vec<u8>> for RawBuf {
    fn encode_key(k: &Vec<u8>, buf: &mut [u8]) -> Result<usize, CodecError> {
        let size = k.len();
        buf[..size].copy_from_slice(k.as_slice());
        Ok(size)
    }

    fn decode_key(buf: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(buf.to_vec())
    }

    #[inline]
    fn encoded_len(key: &Vec<u8>) -> usize {
        key.len()
    }
}

impl ValueCodec<Vec<u8>> for RawBuf {
    fn encode_value(value: &Vec<u8>, out: &mut [u8]) -> Result<usize, CodecError> {
        let size = value.len();
        out[..size].copy_from_slice(value.as_slice());
        Ok(size)
    }

    fn decode_value(bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(bytes.to_vec())
    }

    #[inline]
    fn encoded_len(value: &Vec<u8>) -> usize {
        value.len()
    }
}

/// Converts between a page buffer and a [`NodeView`]. The page is used as is
/// (no transformation); `decode` checks its structure.
pub struct NoopNodeViewCodec;

impl NoopNodeViewCodec {
    pub fn decode(buf: &[u8; PAGE_SIZE]) -> Result<NodeView, CodecError> {
        let node_type = buf
            .first()
            .copied()
            .ok_or_else(|| CodecError::DecodeFailure {
                msg: "Buffer too small to read node type".to_string(),
            })?;
        match node_type {
            LEAF_NODE_TAG => {
                // Leaf node
                let page = LeafPage::from_bytes(buf)
                    .and_then(|page| page.validate().map(|()| page))
                    .map_err(|e| CodecError::DecodeFailure { msg: e.to_string() })?;
                Ok(NodeView::Leaf {
                    page: *page,
                    page_id: None,
                })
            }
            INTERNAL_NODE_TAG => {
                // Internal node
                let page = InternalPage::from_bytes(buf)
                    .and_then(|page| page.validate().map(|()| page))
                    .map_err(|e| CodecError::DecodeFailure { msg: e.to_string() })?;
                Ok(NodeView::Internal {
                    page: *page,
                    page_id: None,
                })
            }
            _ => Err(CodecError::DecodeFailure {
                msg: "Invalid node type tag in page".to_string(),
            }),
        }
    }

    pub fn encode(node: &NodeView) -> Result<&[u8; PAGE_SIZE], CodecError> {
        match node {
            NodeView::Leaf { page, .. } => page
                .to_bytes()
                .map_err(|e| CodecError::EncodeFailure { msg: e.to_string() }),
            NodeView::Internal { page, .. } => page
                .to_bytes()
                .map_err(|e| CodecError::EncodeFailure { msg: e.to_string() }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_beu64_key_codec() {
        let key: u64 = 1_234_567_890_123_456_789;
        let mut buf = [0u8; 8];
        let encoded_size = BeU64::encode_key(&key, &mut buf).unwrap();
        assert_eq!(encoded_size, 8);
        let decoded_key: u64 = BeU64::decode_key(&buf).unwrap();
        assert_eq!(key, decoded_key);
    }

    #[test]
    fn test_utf8_key_codec() {
        let key = String::from("hello");
        let mut buf = [0u8; 10];
        let encoded_size = Utf8::encode_key(&key, &mut buf).unwrap();
        assert_eq!(encoded_size, 5);
        let decoded_key = Utf8::decode_key(&buf[..encoded_size]).unwrap();
        assert_eq!(key, decoded_key);
    }

    #[test]
    fn test_rawbuf_key_codec() {
        let key = vec![1u8, 2, 3, 4, 5];
        let mut buf = [0u8; 10];
        let encoded_size = RawBuf::encode_key(&key, &mut buf).unwrap();
        assert_eq!(encoded_size, 5);
        let decoded_key = RawBuf::decode_key(&buf[..encoded_size]).unwrap();
        assert_eq!(key, decoded_key);
    }
}
