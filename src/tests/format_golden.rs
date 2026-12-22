//! Golden-bytes tests: each on-disk structure is written by the production
//! code and compared byte for byte with a constant written out by hand from
//! the documented layout (ARCHITECTURE.md, *On-disk format*).
//!
//! They pin field order, sizes, byte order, tag and id values, and the
//! checksum algorithm and coverage. The expected CRC-32C values were computed
//! independently of this crate's `crc32c` dependency. A failure here means the
//! file format changed: that needs a format version bump or a feature flag,
//! never an update of the constant alone.

use crate::api::{KeyCodec, KeyEncodingId, ValueCodec};
use crate::database::manifest::ManifestRec;
use crate::database::manifest::writer::ManifestWriter;
use crate::database::metadata::{Metadata, new_metadata_page_with_object};
use crate::database::superblock::write_freepages_snapshot;
use crate::keyfmt::KeyFormat;
use crate::keyfmt::raw::RawFormat;
use crate::layout::PAGE_SIZE;
use crate::page::{InternalPage, LeafPage};
use crate::storage::PageStorage;
use crate::storage::file_page_storage::FilePageStorage;
use crate::storage::metadata_manager::MetadataManager;
use tempfile::TempDir;

/// Parses hex bytes separated by whitespace; `//` starts a comment that runs
/// to the end of the line.
fn hex(s: &str) -> Vec<u8> {
    s.lines()
        .flat_map(|line| line.split("//").next().unwrap().split_whitespace())
        .map(|b| u8::from_str_radix(b, 16).expect("two hex digits"))
        .collect()
}

/// Asserts that `page` starts with `head`, ends with `tail`, and is zero in
/// between.
fn assert_page(page: &[u8], head: &[u8], tail: &[u8]) {
    assert_eq!(page.len(), PAGE_SIZE);
    assert_eq!(&page[..head.len()], head, "page head");
    assert_eq!(&page[PAGE_SIZE - tail.len()..], tail, "page tail");
    let gap = &page[head.len()..PAGE_SIZE - tail.len()];
    assert!(gap.iter().all(|&b| b == 0), "bytes between head and tail");
}

#[test]
fn superblock() {
    let dir = TempDir::new().unwrap();
    drop(crate::api::Db::open(dir.path()).unwrap());
    let file = std::fs::read(dir.path().join("data.db")).unwrap();

    let expected = hex("
        53 55 50 52                // magic \"SUPR\"
        02 00 00 00                // version 2
        01 00 00 00 00 00 00 00    // gen_id (reserved, 1)
        00 10 00 00 00 00 00 00    // page_size 4096
        00 00 00 00 00 00 00 00    // compat_flags
        00 00 00 00 00 00 00 00    // incompat_flags
        e2 17 5d 5d                // crc32c over bytes 0..40
        00 00 00 00                // pad
    ");
    assert_page(&file[..PAGE_SIZE], &expected, &[]);
}

#[test]
fn metadata_slot() {
    let dir = TempDir::new().unwrap();
    let storage = FilePageStorage::open(dir.path().join("data.db")).unwrap();
    // root 7, tree id 3, txn 5, height 1, order 64, size 0; the checksum
    // field is filled in by write_metadata.
    let mut page = new_metadata_page_with_object(&Metadata {
        root_node_id: 7,
        id: 3,
        txn_id: 5,
        height: 1,
        order: 64,
        size: 0,
        checksum: 0,
    });
    MetadataManager::write_metadata(&storage, 2, &mut page).unwrap();
    let mut buf = [0u8; PAGE_SIZE];
    storage.read_page(2, &mut buf).unwrap();

    let expected = hex("
        07 00 00 00 00 00 00 00    // root_node_id
        03 00 00 00 00 00 00 00    // tree id
        05 00 00 00 00 00 00 00    // txn_id
        01 00 00 00 00 00 00 00    // height
        40 00 00 00 00 00 00 00    // order 64
        00 00 00 00 00 00 00 00    // size (reserved, 0)
        bc d3 15 36 00 00 00 00    // crc32c over bytes 0..48, as u64
    ");
    assert_page(&buf, &expected, &[]);
}

#[test]
fn manifest_records() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("manifest.log");
    let mut w = ManifestWriter::open(&path, 0).unwrap();
    w.append(ManifestRec::CreateTree {
        seq: 0,
        id: 3,
        meta_a: 4,
        meta_b: 5,
        name: "t".into(),
        key_encoding: KeyEncodingId::Utf8,
        key_format: KeyFormat::Raw(RawFormat),
        encoding_version: 1,
        order: 64,
        root_id: 6,
        height: 1,
        size: 0,
    })
    .unwrap();
    w.append(ManifestRec::RenameTree {
        seq: 0,
        id: 3,
        new_name: "u".into(),
    })
    .unwrap();
    w.append(ManifestRec::DeleteTree { seq: 0, id: 3 }).unwrap();
    drop(w);

    let expected = hex("
        01                         // tag CreateTree
        5d 00 00 00                // payload length 93
        01 00 00 00 00 00 00 00    // seq 1
        03 00 00 00 00 00 00 00    // tree id
        01 00 00 00 74             // name: u32 length, \"t\"
        04 00 00 00 00 00 00 00    // meta_a
        05 00 00 00 00 00 00 00    // meta_b
        02 00 00 00 00 00 00 00    // key encoding: Utf8
        00 00 00 00 00 00 00 00    // key format: Raw
        01 00 00 00 00 00 00 00    // encoding version
        40 00 00 00 00 00 00 00    // order 64
        06 00 00 00 00 00 00 00    // root id
        01 00 00 00 00 00 00 00    // height
        00 00 00 00 00 00 00 00    // size (reserved, 0)
        ef e8 04 8f                // crc32c over tag, length, payload

        03                         // tag RenameTree
        15 00 00 00                // payload length 21
        02 00 00 00 00 00 00 00    // seq 2
        03 00 00 00 00 00 00 00    // tree id
        01 00 00 00 75             // new name: u32 length, \"u\"
        94 78 0c ef                // crc32c

        02                         // tag DeleteTree
        10 00 00 00                // payload length 16
        03 00 00 00 00 00 00 00    // seq 3
        03 00 00 00 00 00 00 00    // tree id
        12 9c f9 66                // crc32c
    ");
    assert_eq!(std::fs::read(&path).unwrap(), expected);
}

#[test]
fn freelist_snapshot() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("freelist.snapshot");
    write_freepages_snapshot(&path, 10, &[8, 9]).unwrap();

    let expected = hex("
        46 4c 53 31                // magic \"FLS1\"
        02 00                      // version 2
        00 00                      // pad
        0a 00 00 00 00 00 00 00    // next_page_id 10
        02 00 00 00                // count
        2b 60 3c b2                // crc32c over bytes 0..20 and the ids
        08 00 00 00 00 00 00 00    // free page 8
        09 00 00 00 00 00 00 00    // free page 9
    ");
    assert_eq!(std::fs::read(&path).unwrap(), expected);
}

/// A leaf with keys 1 and 2 (`u64`) and values "x" and "yz" (`String`),
/// built the way the node codec builds it.
#[test]
fn leaf_page() {
    let mut page = LeafPage::new(KeyFormat::Raw(RawFormat));
    page.insert_encoded(
        &KeyCodec::encode(&1u64),
        &ValueCodec::encode(&"x".to_string()),
    )
    .unwrap();
    page.insert_encoded(
        &KeyCodec::encode(&2u64),
        &ValueCodec::encode(&"yz".to_string()),
    )
    .unwrap();

    // Offsets in the slots and values_hi are relative to the end of the
    // 12-byte header.
    let head = hex("
        01                         // kind: leaf
        00                         // key format: Raw
        02 00                      // key_count
        14 00                      // key_block_len 20
        f1 0f                      // values_hi 4081
        00 00 00 00                // checksum (reserved, 0)
        08 00 00 00 00 00 00 00 00 01   // key 1: u16 length, big-endian u64
        08 00 00 00 00 00 00 00 00 02   // key 2
        f3 0f 01 00                // slot 0: value at 4083, length 1
        f1 0f 02 00                // slot 1: value at 4081, length 2
    ");
    let tail = hex("
        79 7a                      // \"yz\" at 4081
        78                         // \"x\" at 4083
    ");
    assert_page(page.to_bytes().unwrap(), &head, &tail);
}

/// An internal node with children 7 and 9 split by separator key 5 (`u64`),
/// built the way the node codec builds it.
#[test]
fn internal_page() {
    let mut page = InternalPage::new(KeyFormat::Raw(RawFormat));
    page.write_child_at(0, 7).unwrap();
    page.insert_separator(0, &KeyCodec::encode(&5u64), 9)
        .unwrap();

    let head = hex("
        00                         // kind: internal
        00                         // key format: Raw
        01 00                      // key_count
        0a 00                      // key_block_len 10
        00 00                      // reserved
        00 00 00 00                // checksum (reserved, 0)
        08 00 00 00 00 00 00 00 00 05   // key 5: u16 length, big-endian u64
        07 00 00 00 00 00 00 00    // child 0
        09 00 00 00 00 00 00 00    // child 1
    ");
    assert_page(page.to_bytes().unwrap(), &head, &[]);
}

/// The built-in key and value encodings are stored in pages, and the key
/// encoding id in the manifest.
#[test]
fn builtin_encodings() {
    assert_eq!(
        <u64 as KeyCodec>::encode(&0x0102),
        hex("00 00 00 00 00 00 01 02")
    );
    assert_eq!(
        <i64 as KeyCodec>::encode(&-2),
        hex("7f ff ff ff ff ff ff fe")
    );
    assert_eq!(
        <i64 as KeyCodec>::encode(&1),
        hex("80 00 00 00 00 00 00 01")
    );
    assert_eq!(<String as KeyCodec>::encode(&"é".into()), hex("c3 a9"));
    assert_eq!(<Vec<u8> as KeyCodec>::encode(&vec![0, 0xff]), hex("00 ff"));

    assert_eq!(
        <u64 as ValueCodec>::encode(&0x0102),
        hex("00 00 00 00 00 00 01 02")
    );
    assert_eq!(
        <i64 as ValueCodec>::encode(&-2),
        hex("7f ff ff ff ff ff ff fe")
    );
    assert_eq!(<String as ValueCodec>::encode(&"é".into()), hex("c3 a9"));
    assert_eq!(
        <Vec<u8> as ValueCodec>::encode(&vec![0, 0xff]),
        hex("00 ff")
    );

    let ids = [
        KeyEncodingId::BeU64,
        KeyEncodingId::BeI64,
        KeyEncodingId::Utf8,
        KeyEncodingId::RawBytes,
    ];
    assert_eq!(ids.map(|id| id as u64), [0, 1, 2, 3]);
}
