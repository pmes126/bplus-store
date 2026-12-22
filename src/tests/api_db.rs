//! Tests for the public embedded API: Db, Tree<K,V>, `WriteTxn`, `RangeIter`.

use crate::api::{ApiError, Db};
use crate::database::manifest::reader::ManifestReader;
use crate::database::manifest::writer::ManifestWriter;
use crate::database::manifest::{ManifestRec, TAG_DELETE_TREE};
use crate::database::{self, DatabaseError};
use crate::storage::file_page_storage::FilePageStorage;
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Db lifecycle
// ---------------------------------------------------------------------------

#[test]
fn open_creates_database_in_empty_dir() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path());
    assert!(db.is_ok(), "Db::open should succeed on an empty directory");
}

#[test]
fn create_tree_returns_handle() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("test", 64);
    assert!(tree.is_ok(), "create_tree should return a Tree handle");
}

#[test]
fn open_tree_after_create() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, String>("my_tree", 32).unwrap();
    let reopened = db.open_tree::<u64, String>("my_tree");
    assert!(
        reopened.is_ok(),
        "open_tree should find a previously created tree"
    );
}

#[test]
fn open_tree_missing_returns_error() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let result = db.open_tree::<u64, String>("nonexistent");
    assert!(result.is_err(), "open_tree on missing tree should fail");
}

#[test]
fn tree_open_or_create_creates_when_absent() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.tree::<u64, String>("auto", 64);
    assert!(tree.is_ok(), "tree() should create when absent");
}

#[test]
fn tree_open_or_create_opens_when_present() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let _t1 = db.create_tree::<u64, String>("reuse", 64).unwrap();

    // tree() should succeed (open existing), not create a duplicate.
    let t2 = db.tree::<u64, String>("reuse", 64);
    assert!(
        t2.is_ok(),
        "tree() should open an existing tree without error"
    );
}

// ---------------------------------------------------------------------------
// Tree<K,V> typed CRUD
// ---------------------------------------------------------------------------

#[test]
fn put_and_get_u64_string() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    tree.put(&42, &"answer".to_string()).unwrap();
    assert_eq!(tree.get(&42).unwrap().as_deref(), Some("answer"));
}

#[test]
fn put_and_get_string_string() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<String, String>("t", 64).unwrap();

    tree.put(&"hello".to_string(), &"world".to_string())
        .unwrap();
    assert_eq!(
        tree.get(&"hello".to_string()).unwrap().as_deref(),
        Some("world")
    );
}

#[test]
fn put_and_get_bytes() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<Vec<u8>, Vec<u8>>("t", 64).unwrap();

    tree.put(&b"key".to_vec(), &b"val".to_vec()).unwrap();
    assert_eq!(tree.get(&b"key".to_vec()).unwrap(), Some(b"val".to_vec()));
}

#[test]
fn put_and_get_i64_key() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<i64, String>("t", 64).unwrap();

    tree.put(&-42, &"negative".to_string()).unwrap();
    tree.put(&0, &"zero".to_string()).unwrap();
    tree.put(&42, &"positive".to_string()).unwrap();

    assert_eq!(tree.get(&-42).unwrap().as_deref(), Some("negative"));
    assert_eq!(tree.get(&0).unwrap().as_deref(), Some("zero"));
    assert_eq!(tree.get(&42).unwrap().as_deref(), Some("positive"));
}

#[test]
fn get_missing_key_returns_none() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    assert_eq!(tree.get(&999).unwrap(), None);
}

#[test]
fn put_overwrites_existing_value() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    tree.put(&1, &"first".to_string()).unwrap();
    tree.put(&1, &"second".to_string()).unwrap();
    assert_eq!(tree.get(&1).unwrap().as_deref(), Some("second"));
}

#[test]
fn delete_removes_key() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    tree.put(&1, &"val".to_string()).unwrap();
    tree.delete(&1).unwrap();
    assert_eq!(tree.get(&1).unwrap(), None);
}

#[test]
fn delete_reports_whether_the_key_was_present() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    assert!(!tree.delete(&999).unwrap(), "absent key");
    tree.put(&1, &"v".to_string()).unwrap();
    assert!(tree.delete(&1).unwrap(), "present key");
    assert!(!tree.delete(&1).unwrap(), "already deleted");
    assert_eq!(tree.get(&1).unwrap(), None);
}

/// A delete of an absent key inside a transaction does nothing; the
/// transaction's other operations still commit.
#[test]
fn txn_delete_of_an_absent_key_is_a_no_op() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    tree.put(&1, &"a".to_string()).unwrap();
    let mut txn = tree.txn();
    txn.delete(&999);
    txn.delete(&1);
    txn.insert(&2, &"b".to_string());
    txn.commit().unwrap();
    assert_eq!(tree.get(&1).unwrap(), None);
    assert_eq!(tree.get(&2).unwrap().as_deref(), Some("b"));
    assert_eq!(tree.len().unwrap(), 1);
}

/// Creating a tree under a taken name used to succeed and orphan the existing
/// tree: the name opened a new, empty tree and the old data was unreachable.
#[test]
fn create_tree_rejects_an_existing_name() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("a", 64).unwrap();
        a.put(&1, &"one".to_string()).unwrap();
        let err = db
            .create_tree::<u64, String>("a", 64)
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(&err, ApiError::TreeExists(n) if n == "a"),
            "{err:?}"
        );
        let a = db.open_tree::<u64, String>("a").unwrap();
        assert_eq!(a.get(&1).unwrap().as_deref(), Some("one"));
    }
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.list_trees(), vec!["a".to_string()]);
    let a = db.open_tree::<u64, String>("a").unwrap();
    assert_eq!(a.get(&1).unwrap().as_deref(), Some("one"));
}

/// Concurrent creates of one name: exactly one succeeds.
#[test]
fn concurrent_creates_of_one_name_admit_one() {
    let dir = TempDir::new().unwrap();
    let db = std::sync::Arc::new(Db::open(dir.path()).unwrap());
    for round in 0..20 {
        let name = format!("x{round}");
        let start = std::sync::Arc::new(std::sync::Barrier::new(8));
        let created: usize = (0..8)
            .map(|_| {
                let (db, start, name) = (
                    std::sync::Arc::clone(&db),
                    std::sync::Arc::clone(&start),
                    name.clone(),
                );
                std::thread::spawn(move || {
                    start.wait();
                    db.create_tree::<u64, String>(&name, 64).is_ok()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum();
        assert_eq!(created, 1, "{name}");
    }
    assert_eq!(db.list_trees().len(), 20);
}

/// Renaming onto a taken name used to orphan the tree that had it.
#[test]
fn rename_tree_rejects_an_existing_name() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, String>("a", 64)
            .unwrap()
            .put(&1, &"a".to_string())
            .unwrap();
        db.create_tree::<u64, String>("b", 64)
            .unwrap()
            .put(&1, &"b".to_string())
            .unwrap();
        let err = db.rename_tree("b", "a").unwrap_err();
        assert!(
            matches!(&err, ApiError::TreeExists(n) if n == "a"),
            "{err:?}"
        );
        db.rename_tree("a", "a").unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    let mut names = db.list_trees();
    names.sort();
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    for name in ["a", "b"] {
        let t = db.open_tree::<u64, String>(name).unwrap();
        assert_eq!(t.get(&1).unwrap().as_deref(), Some(name));
    }
}

/// Opening a tree with a key type of another encoding used to succeed and
/// decode its keys as garbage.
#[test]
fn open_tree_rejects_a_different_key_type() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, String>("t", 64).unwrap();
    let err = db.open_tree::<String, String>("t").map(|_| ()).unwrap_err();
    assert!(
        matches!(
            err,
            ApiError::IncompatibleKeyType {
                expected: crate::api::KeyEncodingId::BeU64
            }
        ),
        "{err:?}"
    );
    assert!(db.open_tree::<i64, String>("t").is_err());
    db.open_tree::<u64, Vec<u8>>("t").unwrap();
}

/// Errors a caller can act on arrive as their own variants, not as strings.
#[test]
fn errors_are_typed() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<u64, String>("t", 64).unwrap();

    let err = db.open_tree::<u64, String>("nope").map(|_| ()).unwrap_err();
    assert!(
        matches!(&err, ApiError::TreeNotFound(n) if n == "nope"),
        "{err:?}"
    );
    let err = db.drop_tree("nope").unwrap_err();
    assert!(
        matches!(&err, ApiError::TreeNotFound(n) if n == "nope"),
        "{err:?}"
    );
    let err = db.rename_tree("nope", "x").unwrap_err();
    assert!(
        matches!(&err, ApiError::TreeNotFound(n) if n == "nope"),
        "{err:?}"
    );

    let err = Db::open(dir.path()).map(|_| ()).unwrap_err();
    assert!(matches!(err, ApiError::Locked), "{err:?}");

    let big = "x".repeat(crate::api::MAX_ENTRY_PAYLOAD);
    let err = t.put(&1, &big).unwrap_err();
    assert!(
        matches!(err, ApiError::EntryTooLarge { len, max }
            if len == 8 + big.len() && max == crate::api::MAX_ENTRY_PAYLOAD),
        "{err:?}"
    );
    t.put(&1, &"x".repeat(crate::api::MAX_ENTRY_PAYLOAD - 8))
        .unwrap();
}

/// `Db::tree` creates a tree only when none has the name. It used to create
/// on any open error, which also hides the real error.
#[test]
fn db_tree_creates_only_a_missing_tree() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.tree::<u64, String>("t", 64)
        .unwrap()
        .put(&1, &"v".to_string())
        .unwrap();
    let t = db.tree::<u64, String>("t", 64).unwrap();
    assert_eq!(t.get(&1).unwrap().as_deref(), Some("v"));
    let err = db.tree::<String, String>("t", 64).map(|_| ()).unwrap_err();
    assert!(
        matches!(err, ApiError::IncompatibleKeyType { .. }),
        "{err:?}"
    );
}

/// A range whose end is not after its start is empty.
#[test]
fn reversed_range_is_empty() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<u64, String>("t", 4).unwrap();
    for i in 0..100u64 {
        t.put(&i, &"v".to_string()).unwrap();
    }
    assert_eq!(t.range(&50, &10).unwrap().count(), 0);
    assert_eq!(t.range(&50, &50).unwrap().count(), 0);
    assert_eq!(t.range(&10, &50).unwrap().count(), 40);
}

/// Open tells a damaged superblock from one written by an incompatible build.
#[test]
fn open_reports_corruption_and_incompatible_versions_apart() {
    use crate::database::superblock::Superblock;
    use std::os::unix::fs::FileExt;
    use zerocopy::AsBytes;

    let dir = TempDir::new().unwrap();
    drop(Db::open(dir.path()).unwrap());
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join("data.db"))
        .unwrap();
    let mut buf = [0u8; std::mem::size_of::<Superblock>()];
    file.read_exact_at(&mut buf, 0).unwrap();
    let good = *Superblock::from_bytes(&buf).unwrap();

    let mut sb = good;
    sb.version += 1;
    file.write_all_at(sb.with_crc().as_bytes(), 0).unwrap();
    let err = Db::open(dir.path()).map(|_| ()).unwrap_err();
    assert!(matches!(err, ApiError::IncompatibleFormat(_)), "{err:?}");

    file.write_all_at(good.as_bytes(), 0).unwrap();
    file.write_all_at(&[0xFF], 20).unwrap();
    let err = Db::open(dir.path()).map(|_| ()).unwrap_err();
    assert!(matches!(err, ApiError::Corruption(_)), "{err:?}");

    file.write_all_at(good.as_bytes(), 0).unwrap();
    Db::open(dir.path()).unwrap();
}

/// A user codec returns its own error from `decode`; callers get it back
/// from `ApiError::Decode` intact, by downcasting, from `get` and from scans.
#[test]
fn a_codec_error_reaches_the_caller_intact() {
    use crate::api::{DecodeError, ValueCodec};
    use std::error::Error;

    #[derive(Debug, PartialEq)]
    struct BadVersion(u8);
    impl std::fmt::Display for BadVersion {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "unknown record version {}", self.0)
        }
    }
    impl Error for BadVersion {}

    /// A record with a version byte: only version 1 decodes.
    struct Record(Vec<u8>);
    impl ValueCodec for Record {
        fn encode(&self) -> Vec<u8> {
            self.0.clone()
        }
        fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
            match bytes.first() {
                Some(1) => Ok(Self(bytes.to_vec())),
                Some(&v) => Err(DecodeError::new(BadVersion(v))),
                None => Err(DecodeError::new("empty record")),
            }
        }
    }

    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<u64, Record>("t", 64).unwrap();
    t.put(&1, &Record(vec![1, 10])).unwrap();
    t.put(&2, &Record(vec![7, 20])).unwrap();
    t.put(&3, &Record(vec![])).unwrap();

    assert!(t.get(&1).unwrap().is_some());
    let check = |err: ApiError, expected: Option<BadVersion>| {
        let ApiError::Decode(e) = &err else {
            panic!("expected Decode, got {err:?}")
        };
        assert_eq!(e.get_ref().downcast_ref::<BadVersion>(), expected.as_ref());
        // The message appears once: not repeated by a source in the chain.
        assert!(err.source().is_none());
    };
    assert_eq!(
        t.get(&2).map(|_| ()).unwrap_err().to_string(),
        "decode: unknown record version 7"
    );
    check(t.get(&2).map(|_| ()).unwrap_err(), Some(BadVersion(7)));
    let err = t.get(&3).map(|_| ()).unwrap_err();
    assert_eq!(err.to_string(), "decode: empty record");
    check(err, None);

    let mut scan = t.range_from(&0).unwrap();
    assert!(scan.next().unwrap().is_ok());
    check(
        scan.next().unwrap().map(|_| ()).unwrap_err(),
        Some(BadVersion(7)),
    );
}

/// A built-in codec reports bytes it cannot decode as `ApiError::Decode`.
#[test]
fn builtin_codecs_report_undecodable_bytes() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, Vec<u8>>("t", 64)
        .unwrap()
        .put(&1, &vec![0xFF, 0xFE])
        .unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    let err = t.get(&1).map(|_| ()).unwrap_err();
    assert!(matches!(err, ApiError::Decode(_)), "{err:?}");
}

#[test]
fn len_and_is_empty() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    assert!(tree.is_empty().unwrap());
    assert_eq!(tree.len().unwrap(), 0);

    tree.put(&1, &"a".to_string()).unwrap();
    assert!(!tree.is_empty().unwrap());
}

/// Long keys fill internal pages by bytes before they reach the order's key
/// count. A full internal page must report `PageFull` (and split), not panic:
/// its capacity check once undercounted the child pointers and compared
/// against the page size instead of the buffer after the header.
#[test]
fn long_keys_split_full_internal_pages() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    for len in (64..=480).step_by(16) {
        let tree = db
            .create_tree::<String, u64>(&format!("k{len}"), 64)
            .unwrap();
        let key = |i: u64| format!("{i:0>len$}");
        let mut txn = tree.txn();
        for i in 0..1_500u64 {
            txn.insert(&key(i), &i);
        }
        txn.commit()
            .unwrap_or_else(|e| panic!("key length {len}: {e}"));
        assert_eq!(tree.len().unwrap(), 1_500, "key length {len}");
        for i in (0..1_500u64).step_by(97) {
            assert_eq!(tree.get(&key(i)).unwrap(), Some(i), "key length {len}");
        }
    }
}

/// Keys up to `MAX_KEY_LEN` work even when every key is that long (internal
/// nodes then hold three keys, the fewest that can split); one byte more is
/// rejected before anything is written, from `put` and from a transaction.
#[test]
fn keys_up_to_max_key_len_split_and_longer_keys_are_rejected() {
    use crate::api::{ApiError, MAX_KEY_LEN};

    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<Vec<u8>, u64>("t", 64).unwrap();
    let key = |len: usize, i: u64| {
        let mut k = vec![b'k'; len - 8];
        k.extend_from_slice(&i.to_be_bytes());
        k
    };

    let mut txn = tree.txn();
    for i in 0..500u64 {
        txn.insert(&key(MAX_KEY_LEN, i), &i);
    }
    txn.commit().unwrap();
    assert_eq!(tree.len().unwrap(), 500);
    for i in (0..500u64).step_by(37) {
        assert_eq!(tree.get(&key(MAX_KEY_LEN, i)).unwrap(), Some(i));
    }

    let too_long = key(MAX_KEY_LEN + 1, 0);
    let err = tree.put(&too_long, &0).unwrap_err();
    assert!(
        matches!(err, ApiError::KeyTooLarge { len, max } if len == MAX_KEY_LEN + 1 && max == MAX_KEY_LEN),
        "put: {err:?}"
    );
    let mut txn = tree.txn();
    txn.insert(&key(8, 1_000), &1_000);
    txn.insert(&too_long, &0);
    let err = txn.commit().unwrap_err();
    assert!(matches!(err, ApiError::KeyTooLarge { .. }), "txn: {err:?}");
    assert_eq!(
        tree.len().unwrap(),
        500,
        "a rejected transaction writes nothing"
    );
}

/// Orders below `MIN_ORDER` are rejected without creating the tree; the
/// minimum itself works.
#[test]
fn create_tree_rejects_orders_below_min_order() {
    use crate::api::{ApiError, MIN_ORDER};

    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    for order in 0..MIN_ORDER {
        let err = db
            .create_tree::<u64, u64>(&format!("o{order}"), order)
            .err()
            .expect("order below the minimum");
        assert!(
            matches!(err, ApiError::InvalidOrder { order: o, min } if o == order && min == MIN_ORDER),
            "order {order}: {err:?}"
        );
    }
    assert!(db.list_trees().is_empty(), "no tree is created");

    let tree = db.create_tree::<u64, u64>("min", MIN_ORDER).unwrap();
    let mut txn = tree.txn();
    for i in 0..500u64 {
        txn.insert(&i, &i);
    }
    txn.commit().unwrap();
    assert_eq!(tree.len().unwrap(), 500);
    for i in 0..500u64 {
        assert_eq!(tree.get(&i).unwrap(), Some(i));
    }
}

// ---------------------------------------------------------------------------
// Overwrites (a leaf reclaims the bytes of replaced values)
// ---------------------------------------------------------------------------

/// Puts `rounds` values of `val_len` bytes to one key, checking each read.
fn overwrite_one_key(val_len: usize, rounds: usize) {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<u64, Vec<u8>>("t", 64).unwrap();
    for i in 0..rounds {
        let v = vec![(i % 251) as u8; val_len];
        t.put(&7, &v).unwrap();
        assert_eq!(t.get(&7).unwrap(), Some(v), "after put #{}", i + 1);
    }
    assert_eq!(t.len().unwrap(), 1);
}

#[test]
fn overwrite_one_key_with_large_values_many_times() {
    // Used to panic on the 5th put: the arena never reclaimed old values,
    // and the lone key's leaf was split into an empty leaf.
    overwrite_one_key(1500, 200);
}

#[test]
fn overwrite_one_key_with_small_values_many_times() {
    // Used to panic after ~1,500 puts.
    overwrite_one_key(8, 5000);
}

#[test]
fn overwrite_many_keys_with_growing_and_shrinking_values() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<u64, Vec<u8>>("t", 64).unwrap();
    let sizes = [1usize, 600, 40, 1500, 0, 300];
    let n = 300u64;
    for round in 0..sizes.len() * 3 {
        for key in 0..n {
            let len = sizes[(round + key as usize) % sizes.len()];
            t.put(&key, &vec![(round % 251) as u8; len]).unwrap();
        }
        for key in 0..n {
            let len = sizes[(round + key as usize) % sizes.len()];
            assert_eq!(
                t.get(&key).unwrap(),
                Some(vec![(round % 251) as u8; len]),
                "round {round}, key {key}"
            );
        }
    }
    let keys: Vec<u64> = t.range_from(&0).unwrap().map(|e| e.unwrap().0).collect();
    assert_eq!(keys, (0..n).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------
// Deletes with long keys (pages fill by bytes before reaching the order)
// ---------------------------------------------------------------------------

/// Inserts `n` keys of `key_len` bytes, deletes them in `order`, and every
/// `check_every` deletes compares a full scan with a reference set, which
/// catches lost and misordered keys alike.
fn delete_all_and_check(key_len: usize, n: u32, order: &[u32], check_every: usize) {
    use std::collections::BTreeSet;
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<Vec<u8>, Vec<u8>>("t", 64).unwrap();
    let key = |i: u32| {
        let mut k = format!("{i:08}").into_bytes();
        k.resize(key_len, b'x');
        k
    };
    let mut model = BTreeSet::new();
    for i in 0..n {
        t.put(&key(i), &vec![1u8; 8]).unwrap();
        model.insert(key(i));
    }
    for (step, &i) in order.iter().enumerate() {
        assert!(
            t.delete(&key(i)).unwrap(),
            "key_len {key_len}: delete #{step} of key {i}"
        );
        model.remove(&key(i));
        if step % check_every == 0 || step + 1 == order.len() {
            let scan: Vec<Vec<u8>> = t
                .range_from(&Vec::new())
                .unwrap()
                .map(|e| e.unwrap().0)
                .collect();
            assert!(
                scan.iter().eq(model.iter()),
                "key_len {key_len}: tree differs from model after {} deletes",
                step + 1
            );
        }
    }
    assert_eq!(t.len().unwrap(), 0);
}

#[test]
fn delete_long_keys_scattered() {
    // Used to fail with "Index out of bounds" (64- and 100-byte keys: the
    // internal merge put the separator at the wrong index) or PageFull
    // (200- and 400-byte keys: the merge size check left out the separator).
    let n = 4000u32;
    let order: Vec<u32> = (0..n)
        .map(|s| (u64::from(s) * 7919 % u64::from(n)) as u32)
        .collect();
    for key_len in [16, 64, 100, 200, 400, 1000] {
        delete_all_and_check(key_len, n, &order, 100);
    }
}

#[test]
fn delete_long_keys_ascending_and_descending() {
    let n = 3000u32;
    let asc: Vec<u32> = (0..n).collect();
    let desc: Vec<u32> = (0..n).rev().collect();
    for key_len in [64, 200, 1000] {
        delete_all_and_check(key_len, n, &asc, 150);
        delete_all_and_check(key_len, n, &desc, 150);
    }
}

#[test]
fn interleaved_puts_and_deletes_with_long_keys_match_model() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    use std::collections::BTreeMap;
    for key_len in [8usize, 64, 300] {
        let mut rng = StdRng::seed_from_u64(key_len as u64);
        let dir = TempDir::new().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let t = db.create_tree::<Vec<u8>, Vec<u8>>("t", 64).unwrap();
        let mut model = BTreeMap::new();
        for step in 0..6000 {
            let mut k = format!("{:06}", rng.gen_range(0..1500)).into_bytes();
            k.resize(key_len, b'x');
            if rng.gen_bool(0.55) {
                let v = vec![step as u8; rng.gen_range(0..200)];
                t.put(&k, &v).unwrap();
                model.insert(k, v);
            } else {
                assert_eq!(t.delete(&k).unwrap(), model.remove(&k).is_some());
            }
        }
        let scan: Vec<(Vec<u8>, Vec<u8>)> = t
            .range_from(&Vec::new())
            .unwrap()
            .map(|e| e.unwrap())
            .collect();
        assert!(
            scan.iter().eq(model
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>()
                .iter()),
            "key_len {key_len}"
        );
    }
}

/// Keys of very different lengths side by side: borrows and merges then
/// replace parent separators with longer or shorter ones. Fill, then random
/// puts and deletes, then delete everything, comparing a full scan with a
/// reference map along the way.
#[test]
fn mixed_key_lengths_match_model() {
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng, rngs::StdRng};
    use std::collections::BTreeMap;

    const LENS: [usize; 8] = [8, 9, 16, 64, 200, 600, 1000, 1300];
    // Small orders too: at order 64 long keys leave ~10 entries per leaf, and a
    // borrow needs a sibling with more than 32, so borrows never happen. Order
    // 5 seed 0 shortened a separator in place (replace_key_at); order 16 seed
    // 1 borrowed into a nearly full internal node (push_front).
    for (order, seed) in [3u64, 5, 8, 16, 64]
        .into_iter()
        .flat_map(|o| (0..4u64).map(move |s| (o, s)))
    {
        let mut rng = StdRng::seed_from_u64(seed);
        let n = 1500usize;
        // Each id keeps one key; its length is fixed per id.
        let keys: Vec<Vec<u8>> = (0..n)
            .map(|id| {
                let mut k = format!("{id:06}").into_bytes();
                k.resize(*LENS.choose(&mut rng).unwrap(), b'x');
                k
            })
            .collect();

        let dir = TempDir::new().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let t = db.create_tree::<Vec<u8>, Vec<u8>>("t", order).unwrap();
        let mut model = BTreeMap::new();
        let check = |model: &BTreeMap<Vec<u8>, Vec<u8>>, what: &str| {
            let scan: Vec<(Vec<u8>, Vec<u8>)> = t
                .range_from(&Vec::new())
                .unwrap()
                .map(|e| e.unwrap())
                .collect();
            assert!(
                scan.len() == model.len()
                    && scan
                        .iter()
                        .zip(model)
                        .all(|(a, b)| a.0 == *b.0 && a.1 == *b.1),
                "order {order}, seed {seed}: tree differs from model {what}"
            );
        };

        // 1. Fill in random order.
        let mut ids: Vec<usize> = (0..n).collect();
        ids.shuffle(&mut rng);
        for &id in &ids {
            let v = vec![id as u8; rng.gen_range(0..40)];
            t.put(&keys[id], &v).unwrap();
            model.insert(keys[id].clone(), v);
        }
        check(&model, "after fill");

        // 2. Random puts and deletes.
        for step in 0..4000 {
            let id = rng.gen_range(0..n);
            if rng.gen_bool(0.4) {
                let v = vec![step as u8; rng.gen_range(0..40)];
                t.put(&keys[id], &v).unwrap();
                model.insert(keys[id].clone(), v);
            } else {
                let deleted = t.delete(&keys[id]).unwrap_or_else(|e| {
                    panic!("order {order}, seed {seed}: delete at step {step}: {e:?}")
                });
                assert_eq!(
                    deleted,
                    model.remove(&keys[id]).is_some(),
                    "order {order}, seed {seed}, step {step}"
                );
            }
            if step % 250 == 0 {
                check(&model, &format!("at step {step}"));
            }
        }
        check(&model, "after random ops");

        // 3. Delete everything left, in random order.
        let mut left: Vec<Vec<u8>> = model.keys().cloned().collect();
        left.shuffle(&mut rng);
        for (i, k) in left.iter().enumerate() {
            assert!(
                t.delete(k).unwrap_or_else(|e| panic!(
                    "order {order}, seed {seed}: final delete #{i}: {e:?}"
                )),
                "order {order}, seed {seed}: final delete #{i} found nothing"
            );
            model.remove(k);
            if i % 100 == 0 {
                check(&model, &format!("after final delete #{i}"));
            }
        }
        check(&model, "at the end");
        assert_eq!(t.len().unwrap(), 0);
    }
}

/// A borrow replaces the parent's separator with the borrowed key, which can
/// be much longer than the old one. If the parent has no room, the borrow
/// must be skipped (merge or leave underfull), not fail the delete.
#[test]
fn delete_when_borrow_separator_does_not_fit_in_parent() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let t = db.create_tree::<Vec<u8>, Vec<u8>>("t", 5).unwrap();
    for i in 0..=10u8 {
        let len = if matches!(i, 2 | 4 | 6) { 1300 } else { 1 };
        t.put(&vec![i; len], &vec![0]).unwrap();
    }
    t.put(&vec![7; 1000], &vec![0]).unwrap();
    assert!(t.delete(&vec![10]).unwrap());
    assert!(t.delete(&vec![9]).unwrap());
    let keys: Vec<Vec<u8>> = t
        .range_from(&Vec::new())
        .unwrap()
        .map(|e| e.unwrap().0)
        .collect();
    let mut expect: Vec<Vec<u8>> = (0..=8u8)
        .map(|i| vec![i; if matches!(i, 2 | 4 | 6) { 1300 } else { 1 }])
        .collect();
    expect.push(vec![7; 1000]);
    expect.sort();
    assert_eq!(keys, expect);
}

// ---------------------------------------------------------------------------
// Metadata slot fallback
// ---------------------------------------------------------------------------

/// `txn_id` of the record in a metadata slot, read straight from the file
/// (opening the database would make the slots equal).
fn slot_txn(dir: &std::path::Path, slot: u64) -> u64 {
    use std::os::unix::fs::FileExt;
    let file = std::fs::File::open(dir.join("data.db")).unwrap();
    let mut buf = [0u8; 8];
    // Metadata: root_node_id, id, txn_id, ...
    file.read_exact_at(&mut buf, slot * crate::layout::PAGE_SIZE as u64 + 16)
        .unwrap();
    u64::from_le_bytes(buf)
}

fn slot_bytes(dir: &std::path::Path, slot: u64) -> Vec<u8> {
    use std::os::unix::fs::FileExt;
    let file = std::fs::File::open(dir.join("data.db")).unwrap();
    let mut buf = vec![0u8; crate::layout::PAGE_SIZE];
    file.read_exact_at(&mut buf, slot * crate::layout::PAGE_SIZE as u64)
        .unwrap();
    buf
}

fn damage_slot(dir: &std::path::Path, slot: u64) {
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("data.db"))
        .unwrap();
    file.write_all_at(&[0xAB; 64], slot * crate::layout::PAGE_SIZE as u64)
        .unwrap();
}

/// Runs single-put commits that overwrite and delete keys, so commits free
/// pages and later ones reuse them, then crashes. Returns the slots ordered
/// (newest, older), and the contents as of the last commit and the one
/// before it, which are the two records in the slots.
fn churn_then_crash(
    dir: &std::path::Path,
) -> (
    (u64, u64),
    std::collections::BTreeMap<u64, String>,
    std::collections::BTreeMap<u64, String>,
) {
    use std::collections::BTreeMap;
    let db = Db::open(dir).unwrap();
    let t = db.create_tree::<u64, String>("t", 8).unwrap();
    let mut model = BTreeMap::new();
    let mut before_last = BTreeMap::new();
    for round in 0..6u64 {
        for k in 0..300u64 {
            before_last = model.clone();
            if (k + round) % 5 == 0 {
                t.delete(&k).unwrap();
                model.remove(&k);
            } else {
                let v = format!("r{round}-{k}-{}", "x".repeat((k % 40) as usize));
                t.put(&k, &v).unwrap();
                model.insert(k, v);
            }
        }
    }
    let (a, b) = db.meta_pages("t");
    drop(t);
    db.simulate_crash();
    let slots = if slot_txn(dir, a) > slot_txn(dir, b) {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(slot_txn(dir, slots.0), slot_txn(dir, slots.1) + 1);
    (slots, model, before_last)
}

fn scan(t: &crate::api::Tree<u64, String>) -> std::collections::BTreeMap<u64, String> {
    t.range_from(&0).unwrap().map(|e| e.unwrap()).collect()
}

/// The case a single protected slot cannot handle: the newest record is lost
/// after commits have freed and reused pages. The older record's tree must
/// still be intact, so open falls back to it.
#[test]
fn damaged_newest_slot_opens_the_previous_commit() {
    let dir = TempDir::new().unwrap();
    let ((newest, _), _, before_last) = churn_then_crash(dir.path());
    damage_slot(dir.path(), newest);

    let db = Db::open(dir.path()).unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(scan(&t), before_last);
    assert_eq!(t.len().unwrap(), before_last.len() as u64);
    // The tree keeps working, and its pages are not handed out again.
    for k in 0..300u64 {
        t.put(&(k + 10_000), &format!("new-{k}")).unwrap();
    }
    for (k, v) in &before_last {
        assert_eq!(t.get(k).unwrap().as_ref(), Some(v), "key {k}");
    }
    drop(t);
    db.close().unwrap();
    assert_every_page_accounted(dir.path(), "after fallback");
}

/// The window where the older slot's tree is in danger: the next commit has
/// written its pages, reusing pages freed earlier, but crashed before its
/// metadata write replaced that slot. If the newest slot is then damaged,
/// open falls back to the older record, whose pages must not have been
/// reused. (A failed flush stops the commit after its page writes, as a crash
/// would.)
#[test]
fn damaged_newest_slot_after_a_crash_mid_commit_opens_the_previous_commit() {
    use std::collections::BTreeMap;
    let dir = TempDir::new().unwrap();
    let (slots, before_last) = {
        let db = Db::open(dir.path()).unwrap();
        let t = db.create_tree::<u64, String>("t", 8).unwrap();
        let mut model = BTreeMap::new();
        let mut before_last = BTreeMap::new();
        for round in 0..4u64 {
            for k in 0..300u64 {
                before_last = model.clone();
                let v = format!("r{round}-{k}");
                t.put(&k, &v).unwrap();
                model.insert(k, v);
            }
        }
        // The next commits write pages (reusing freed ones), then fail.
        db.inject_flush_failure();
        for k in 0..300u64 {
            if t.put(&k, &"lost".to_string()).is_err() {
                break;
            }
        }
        let slots = db.meta_pages("t");
        drop(t);
        db.simulate_crash();
        (slots, before_last)
    };
    let (a, b) = slots;
    let newest = if slot_txn(dir.path(), a) > slot_txn(dir.path(), b) {
        a
    } else {
        b
    };
    damage_slot(dir.path(), newest);

    let db = Db::open(dir.path()).unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(scan(&t), before_last);
    drop(t);
    db.close().unwrap();
    assert_every_page_accounted(dir.path(), "after fallback");
}

#[test]
fn damaged_older_slot_opens_the_last_commit() {
    let dir = TempDir::new().unwrap();
    let ((_, older), model, _) = churn_then_crash(dir.path());
    damage_slot(dir.path(), older);

    let db = Db::open(dir.path()).unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(scan(&t), model);
}

#[test]
fn open_and_clean_close_leave_equal_slots() {
    let dir = TempDir::new().unwrap();
    let ((newest, older), model, _) = churn_then_crash(dir.path());
    assert_ne!(
        slot_bytes(dir.path(), newest),
        slot_bytes(dir.path(), older)
    );

    // Open repairs the slots: both hold the newest record.
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(
        slot_bytes(dir.path(), newest),
        slot_bytes(dir.path(), older)
    );
    let t = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(scan(&t), model);
    for k in 0..200u64 {
        t.put(&k, &format!("again-{k}")).unwrap();
    }
    drop(t);
    db.close().unwrap();
    assert_eq!(
        slot_bytes(dir.path(), newest),
        slot_bytes(dir.path(), older)
    );
    assert_every_page_accounted(dir.path(), "after clean close");
}

/// Concurrent writers on one tree: some commits skip their metadata write
/// (a newer one covered it), so slots and commits do not pair up one to one.
/// Whichever slot survives, its tree must be intact.
#[test]
fn damaged_slot_after_concurrent_writers_opens_an_intact_tree() {
    for damage_newest in [true, false] {
        let dir = TempDir::new().unwrap();
        let (a, b) = {
            let db = Db::open(dir.path()).unwrap();
            let t = db.create_tree::<u64, String>("t", 8).unwrap();
            std::thread::scope(|s| {
                for w in 0..4u64 {
                    let t = &t;
                    s.spawn(move || {
                        // A commit that keeps losing the CAS race is aborted;
                        // the caller retries it.
                        let retry = |op: &dyn Fn() -> Result<(), ApiError>| loop {
                            match op() {
                                Err(ApiError::TxnAborted) => {}
                                r => break r.unwrap(),
                            }
                        };
                        for round in 0..3u64 {
                            for i in 0..150u64 {
                                let k = w * 1000 + i;
                                retry(&|| t.put(&k, &format!("{k}-{round}")));
                                if i % 7 == round {
                                    retry(&|| t.delete(&k).map(|_| ()));
                                }
                            }
                        }
                    });
                }
            });
            let slots = db.meta_pages("t");
            drop(t);
            db.simulate_crash();
            slots
        };
        let newest = if slot_txn(dir.path(), a) > slot_txn(dir.path(), b) {
            a
        } else {
            b
        };
        let damaged = if damage_newest {
            newest
        } else if newest == a {
            b
        } else {
            a
        };
        damage_slot(dir.path(), damaged);

        let db = Db::open(dir.path()).unwrap();
        let t = db.open_tree::<u64, String>("t").unwrap();
        let entries = scan(&t);
        assert_eq!(t.len().unwrap(), entries.len() as u64);
        for (k, v) in &entries {
            assert!(
                v.starts_with(&format!("{k}-")),
                "damage_newest {damage_newest}: key {k} has value {v}"
            );
        }
        drop(t);
        db.close().unwrap();
        assert_every_page_accounted(dir.path(), "after concurrent writers");
    }
}

#[test]
fn drop_tree_frees_the_pages_held_for_the_other_slot() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let keep = db.create_tree::<u64, String>("keep", 8).unwrap();
        let t = db.create_tree::<u64, String>("t", 8).unwrap();
        for round in 0..3u64 {
            for k in 0..300u64 {
                t.put(&k, &format!("{round}-{k}")).unwrap();
                keep.put(&k, &format!("{round}-{k}")).unwrap();
            }
        }
        drop(t);
        db.drop_tree("t").unwrap();
        drop(keep);
        db.close().unwrap();
    }
    assert_every_page_accounted(dir.path(), "after drop_tree");
}

// ---------------------------------------------------------------------------
// WriteTxn
// ---------------------------------------------------------------------------

#[test]
fn write_txn_batch_commit() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    let mut txn = tree.txn();
    txn.insert(&1, &"one".to_string());
    txn.insert(&2, &"two".to_string());
    txn.insert(&3, &"three".to_string());
    txn.commit().unwrap();

    assert_eq!(tree.get(&1).unwrap().as_deref(), Some("one"));
    assert_eq!(tree.get(&2).unwrap().as_deref(), Some("two"));
    assert_eq!(tree.get(&3).unwrap().as_deref(), Some("three"));
}

#[test]
fn write_txn_mixed_insert_delete() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    // Seed some data.
    tree.put(&1, &"one".to_string()).unwrap();
    tree.put(&2, &"two".to_string()).unwrap();

    // Transaction: insert 3, delete 1.
    let mut txn = tree.txn();
    txn.insert(&3, &"three".to_string());
    txn.delete(&1);
    txn.commit().unwrap();

    assert_eq!(tree.get(&1).unwrap(), None);
    assert_eq!(tree.get(&2).unwrap().as_deref(), Some("two"));
    assert_eq!(tree.get(&3).unwrap().as_deref(), Some("three"));
}

#[test]
fn write_txn_overwrite_same_key_in_batch() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    let mut txn = tree.txn();
    txn.insert(&1, &"first".to_string());
    txn.insert(&1, &"second".to_string());
    txn.commit().unwrap();

    assert_eq!(
        tree.get(&1).unwrap().as_deref(),
        Some("second"),
        "last write in batch should win"
    );
}

#[test]
fn write_txn_empty_commit_is_noop() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    tree.put(&1, &"one".to_string()).unwrap();

    let txn = tree.txn();
    txn.commit().unwrap();

    assert_eq!(tree.get(&1).unwrap().as_deref(), Some("one"));
}

// ---------------------------------------------------------------------------
// RangeIter through typed API
// ---------------------------------------------------------------------------

#[test]
fn range_typed_u64_string() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    for i in 0u64..20 {
        tree.put(&i, &format!("val_{i}")).unwrap();
    }

    let results: Vec<_> = tree
        .range(&5, &10)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert_eq!(results.len(), 5);
    for (offset, (k, v)) in results.iter().enumerate() {
        let expected = 5 + offset as u64;
        assert_eq!(*k, expected);
        assert_eq!(v, &format!("val_{expected}"));
    }
}

#[test]
fn range_from_typed() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    for i in 0u64..10 {
        tree.put(&i, &format!("v{i}")).unwrap();
    }

    let results: Vec<_> = tree
        .range_from(&7)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, 7);
    assert_eq!(results[2].0, 9);
}

#[test]
fn range_empty_result() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    for i in 0u64..10 {
        tree.put(&i, &format!("v{i}")).unwrap();
    }

    let results: Vec<_> = tree
        .range(&100, &200)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert!(results.is_empty());
}

/// Writes `n` keys `k -> "v{k}"` to tree `t` (order 32), closes the database,
/// and returns the live leaf pages with their first key, read from the file.
/// Live means reachable from the committed root: freed pages may still hold
/// old copies of leaves.
fn live_leaves(dir: &std::path::Path, n: u64) -> Vec<(u64, u64)> {
    use std::os::unix::fs::FileExt;
    {
        let db = Db::open(dir).unwrap();
        let t = db.create_tree::<u64, String>("t", 32).unwrap();
        for k in 0..n {
            t.put(&k, &format!("v{k}")).unwrap();
        }
        drop(t);
        db.close().unwrap();
    }
    let live = database::open::<FilePageStorage, _>(dir)
        .unwrap()
        .live_pages();
    let file = std::fs::File::open(dir.join("data.db")).unwrap();
    let mut leaves: Vec<(u64, u64)> = live
        .into_iter()
        .filter_map(|p| {
            // Leaf header: kind u8 (1 = leaf), keyfmt u8, key_count u16, ...
            // (12 bytes); then [u16 len | key], u64 keys big-endian.
            let mut buf = [0u8; 22];
            file.read_exact_at(&mut buf, p * crate::layout::PAGE_SIZE as u64)
                .unwrap();
            (buf[0] == 1 && buf[2..4] != [0, 0])
                .then(|| (p, u64::from_be_bytes(buf[14..22].try_into().unwrap())))
        })
        .collect();
    leaves.sort_by_key(|&(_, first)| first);
    leaves
}

fn write_at(dir: &std::path::Path, offset: u64, bytes: &[u8]) {
    use std::os::unix::fs::FileExt;
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("data.db"))
        .unwrap()
        .write_all_at(bytes, offset)
        .unwrap();
}

/// A scan that cannot read the next leaf must report it, not end as if the
/// range were complete; it used to drop the error and stop. A page that does
/// not decode is `Corruption`, not `Internal` (which means a bug).
#[test]
fn scan_over_a_damaged_leaf_reports_corruption() {
    let dir = TempDir::new().unwrap();
    let n = 3000u64;
    let leaves = live_leaves(dir.path(), n);
    // A leaf in the middle: reached only after moving on from earlier ones.
    let (page, first_key) = leaves[leaves.len() / 2];
    write_at(dir.path(), page * crate::layout::PAGE_SIZE as u64, &[0xFF]); // unknown node kind

    let db = Db::open(dir.path()).unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    let mut scan = t.range_from(&0).unwrap();
    for k in 0..first_key {
        assert_eq!(scan.next().unwrap().unwrap(), (k, format!("v{k}")));
    }
    match scan.next() {
        Some(Err(ApiError::Corruption(msg))) => assert!(msg.contains("node type"), "{msg}"),
        other => panic!(
            "expected Corruption after key {}, got {other:?}",
            first_key - 1
        ),
    }
    assert!(scan.next().is_none(), "the scan ends after the error");
    assert!(matches!(t.get(&first_key), Err(ApiError::Corruption(_))));
}

/// Overwrites `bytes` at `offset` within page `page`.
fn damage_page(dir: &std::path::Path, page: u64, offset: u64, bytes: &[u8]) {
    write_at(dir, page * crate::layout::PAGE_SIZE as u64 + offset, bytes);
}

/// Every operation on a damaged page must return `Corruption`, never panic.
/// Pages are validated when read from disk; before, some damage (an unknown
/// key format, a slot pointing outside the page, a key count larger than the
/// key block) panicked inside the page code.
#[test]
fn damaged_pages_return_corruption_and_never_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    // Leaf header: kind u8, keyfmt u8, key_count u16, key_block_len u16,
    // values_hi u16, checksum u32; the key block starts at 12, slots after it.
    // Internal header: kind, keyfmt, key_count, key_block_len, ...
    let leaf_damage: [(&str, u64, Vec<u8>); 6] = [
        ("unknown key format", 1, vec![9]),
        ("key count too large", 2, 600u16.to_le_bytes().to_vec()),
        ("key block one byte short", 4, vec![]), // filled in below
        (
            "values start past the page",
            6,
            4096u16.to_le_bytes().to_vec(),
        ),
        ("first value runs off the page", 0, vec![]), // filled in below
        ("first value below the arena", 0, vec![]),   // filled in below
    ];
    for (what, offset, bytes) in leaf_damage {
        let dir = TempDir::new().unwrap();
        let n = 3000u64;
        let leaves = live_leaves(dir.path(), n);
        let (page, first_key) = leaves[leaves.len() / 2];
        // Read the leaf's header to build the damage that depends on it.
        let mut header = [0u8; 12];
        {
            use std::os::unix::fs::FileExt;
            std::fs::File::open(dir.path().join("data.db"))
                .unwrap()
                .read_exact_at(&mut header, page * crate::layout::PAGE_SIZE as u64)
                .unwrap();
        }
        let block_len = u16::from_le_bytes([header[4], header[5]]);
        let values_hi = u16::from_le_bytes([header[6], header[7]]);
        let first_slot = 12 + u64::from(block_len);
        let (offset, bytes) = match what {
            "key block one byte short" => (offset, (block_len - 1).to_le_bytes().to_vec()),
            // slot: val_off u16, val_len u16
            "first value runs off the page" => (first_slot + 2, 4000u16.to_le_bytes().to_vec()),
            "first value below the arena" => (first_slot, (values_hi - 1).to_le_bytes().to_vec()),
            _ => (offset, bytes),
        };
        damage_page(dir.path(), page, offset, &bytes);

        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let db = Db::open(dir.path()).unwrap();
            let t = db.open_tree::<u64, String>("t").unwrap();
            let get = t.get(&first_key);
            let put = t.put(&first_key, &"x".to_string());
            let scan: Vec<_> = t.range_from(&0).unwrap().collect();
            (get, put, scan)
        }));
        let Ok((get, put, scan)) = outcome else {
            panic!("{what}: an operation panicked");
        };
        assert!(
            matches!(get, Err(ApiError::Corruption(_))),
            "{what}: get {get:?}"
        );
        assert!(
            matches!(put, Err(ApiError::Corruption(_))),
            "{what}: put {put:?}"
        );
        // The scan reads the leaves before the damaged one, then reports it.
        assert_eq!(scan.len() as u64, first_key + 1, "{what}");
        assert!(
            matches!(scan.last(), Some(Err(ApiError::Corruption(_)))),
            "{what}: scan ended with {:?}",
            scan.last()
        );
    }
}

/// The same for the root, an internal page: nothing can be read past it.
#[test]
fn damaged_internal_page_returns_corruption_and_never_panics() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for (what, offset, bytes) in [
        ("unknown key format", 1u64, vec![9u8]),
        ("key count too large", 2, 60_000u16.to_le_bytes().to_vec()),
    ] {
        let dir = TempDir::new().unwrap();
        live_leaves(dir.path(), 3000);
        let root = database::open::<FilePageStorage, _>(dir.path())
            .unwrap()
            .committed_root("t");
        damage_page(dir.path(), root, offset, &bytes);
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let db = Db::open(dir.path()).unwrap();
            let t = db.open_tree::<u64, String>("t").unwrap();
            (
                t.get(&5),
                t.put(&5, &"x".to_string()),
                t.range_from(&0).err(),
            )
        }));
        let Ok((get, put, scan)) = outcome else {
            panic!("{what}: an operation panicked");
        };
        assert!(
            matches!(get, Err(ApiError::Corruption(_))),
            "{what}: get {get:?}"
        );
        assert!(
            matches!(put, Err(ApiError::Corruption(_))),
            "{what}: put {put:?}"
        );
        assert!(
            matches!(scan, Some(ApiError::Corruption(_))),
            "{what}: scan {scan:?}"
        );
    }
}

/// The commit failpoint fails only the tree it names, changes nothing, and
/// leaks no page; other trees keep committing, and the tree recovers once the
/// failpoint is removed.
#[cfg(feature = "failpoints")]
#[test]
fn commit_failpoint_fails_only_the_named_tree() {
    const FP: &str = "tree::commit::try_commit_failure";
    let scenario = fail::FailScenario::setup();
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("a", 8).unwrap();
        let b = db.create_tree::<u64, String>("b", 8).unwrap();
        for k in 0..100u64 {
            a.put(&k, &format!("a{k}")).unwrap();
        }
        fail::cfg(FP, &format!("return({})", db.tree_id("a"))).unwrap();
        for k in 100..120u64 {
            match a.put(&k, &format!("a{k}")) {
                Err(ApiError::Internal(msg)) => assert!(msg.contains("test injection"), "{msg}"),
                other => panic!("expected the injected failure, got {other:?}"),
            }
            b.put(&k, &format!("b{k}")).unwrap();
        }
        fail::remove(FP);
        a.put(&200, &"a200".to_string()).unwrap();

        assert_eq!(a.len().unwrap(), 101);
        assert_eq!(a.get(&110).unwrap(), None);
        assert_eq!(a.get(&200).unwrap(), Some("a200".to_string()));
        assert_eq!(b.len().unwrap(), 20);
        drop((a, b));
        db.close().unwrap();
    }
    assert_every_page_accounted(dir.path(), "after injected failures");
    scenario.teardown();
}

// ---------------------------------------------------------------------------
// Multiple named trees
// ---------------------------------------------------------------------------

#[test]
fn multiple_named_trees_are_independent() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let users = db.create_tree::<u64, String>("users", 64).unwrap();
    let events = db.create_tree::<u64, String>("events", 64).unwrap();

    users.put(&1, &"alice".to_string()).unwrap();
    events.put(&1, &"login".to_string()).unwrap();

    assert_eq!(users.get(&1).unwrap().as_deref(), Some("alice"));
    assert_eq!(events.get(&1).unwrap().as_deref(), Some("login"));

    // Keys don't leak across trees.
    users.delete(&1).unwrap();
    assert_eq!(users.get(&1).unwrap(), None);
    assert_eq!(
        events.get(&1).unwrap().as_deref(),
        Some("login"),
        "delete in one tree must not affect another"
    );
}

// ---------------------------------------------------------------------------
// Freelist persistence
// ---------------------------------------------------------------------------

#[test]
fn freelist_persists_across_close_and_reopen() {
    let dir = TempDir::new().unwrap();

    // Phase 1: create a tree, insert keys, delete some to generate freed pages.
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.create_tree::<u64, String>("data", 8).unwrap();

        for i in 0u64..50 {
            tree.put(&i, &format!("value-{i}")).unwrap();
        }
        // Delete half the keys to free pages.
        for i in 0u64..25 {
            tree.delete(&i).unwrap();
        }

        // Closing the last handle writes the freelist snapshot.
        drop(tree);
        db.close().unwrap();
    }

    // The snapshot file should exist.
    assert!(
        dir.path().join("freelist.snapshot").exists(),
        "freelist.snapshot should be written on close"
    );

    // Phase 2: reopen — the freed pages should be restored and reused.
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.open_tree::<u64, String>("data").unwrap();

        // Surviving keys are still accessible.
        for i in 25u64..50 {
            assert_eq!(
                tree.get(&i).unwrap().as_deref(),
                Some(format!("value-{i}").as_str()),
                "key {i} should survive close/reopen"
            );
        }

        // Insert new keys — these should reuse freed page IDs rather than
        // growing the file. We can't easily assert on page IDs from the API,
        // but we verify correctness: the inserts succeed and reads work.
        for i in 100u64..150 {
            tree.put(&i, &format!("new-{i}")).unwrap();
        }
        for i in 100u64..150 {
            assert_eq!(
                tree.get(&i).unwrap().as_deref(),
                Some(format!("new-{i}").as_str()),
            );
        }

        drop(tree);
        db.close().unwrap();
    }
}

// ---------------------------------------------------------------------------
// File locking
// ---------------------------------------------------------------------------

#[test]
fn concurrent_open_returns_locked_error() {
    let dir = TempDir::new().unwrap();

    // First open succeeds.
    let _db1 = database::open::<FilePageStorage, _>(dir.path()).expect("first open should succeed");

    // Second open on the same directory should fail with Locked.
    match database::open::<FilePageStorage, _>(dir.path()) {
        Err(DatabaseError::Locked) => {} // expected
        Err(e) => panic!("expected DatabaseError::Locked, got: {e:?}"),
        Ok(_) => panic!("second open should have failed with Locked"),
    }
}

#[test]
fn lock_released_after_drop() {
    let dir = TempDir::new().unwrap();

    {
        let _db =
            database::open::<FilePageStorage, _>(dir.path()).expect("first open should succeed");
        // _db dropped here, releasing the lock.
    }

    // Re-opening should succeed after the previous Database was dropped.
    let _db2 = database::open::<FilePageStorage, _>(dir.path())
        .expect("re-open after drop should succeed");
}

// ---------------------------------------------------------------------------
// Manifest CRC framing
// ---------------------------------------------------------------------------

#[test]
fn manifest_roundtrip_with_crc() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("manifest.log");

    // Write two records.
    {
        let mut w = ManifestWriter::open(&path, 0).unwrap();
        w.append(ManifestRec::DeleteTree { seq: 0, id: 42 })
            .unwrap();
        w.append(ManifestRec::DeleteTree { seq: 0, id: 99 })
            .unwrap();
        w.fsync().unwrap();
    }

    // Read them back.
    let mut r = ManifestReader::open(&path).unwrap();
    let rec1 = r.read_next().unwrap().expect("should read first record");
    let rec2 = r.read_next().unwrap().expect("should read second record");
    assert!(r.read_next().unwrap().is_none(), "no more records");

    match rec1 {
        ManifestRec::DeleteTree { id, .. } => assert_eq!(id, 42),
        other => panic!("unexpected record: {other:?}"),
    }
    match rec2 {
        ManifestRec::DeleteTree { id, .. } => assert_eq!(id, 99),
        other => panic!("unexpected record: {other:?}"),
    }
}

#[test]
fn manifest_truncated_record_returns_none() {
    use std::io::Write;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("manifest.log");

    // Write a valid record, then append a partial (truncated) one.
    {
        let mut w = ManifestWriter::open(&path, 0).unwrap();
        w.append(ManifestRec::DeleteTree { seq: 0, id: 1 }).unwrap();
        w.fsync().unwrap();
    }
    // Append a few garbage bytes to simulate a crash mid-write.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(&[TAG_DELETE_TREE, 0x10, 0x00, 0x00, 0x00])
            .unwrap(); // tag + bogus length
    }

    let mut r = ManifestReader::open(&path).unwrap();
    assert!(
        r.read_next().unwrap().is_some(),
        "first record should be valid"
    );
    // The truncated trailing record should be treated as end-of-valid-data.
    assert!(r.read_next().unwrap().is_none(), "truncated record → None");
}

#[test]
fn manifest_corrupted_crc_returns_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("manifest.log");

    // Write one valid record.
    {
        let mut w = ManifestWriter::open(&path, 0).unwrap();
        w.append(ManifestRec::DeleteTree { seq: 0, id: 7 }).unwrap();
        w.fsync().unwrap();
    }

    // Corrupt the last 4 bytes (the CRC) by flipping bits.
    {
        let data = std::fs::read(&path).unwrap();
        let mut corrupted = data;
        let len = corrupted.len();
        corrupted[len - 1] ^= 0xFF;
        std::fs::write(&path, &corrupted).unwrap();
    }

    let mut r = ManifestReader::open(&path).unwrap();
    let err = r.read_next().expect_err("corrupted CRC should be an error");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("CRC mismatch"),
        "error message should mention CRC: {err}"
    );
}

// ---------------------------------------------------------------------------
// contains_key
// ---------------------------------------------------------------------------

#[test]
fn contains_key_returns_true_for_existing_key() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    tree.put(&1, &"val".to_string()).unwrap();
    assert!(tree.contains_key(&1).unwrap());
}

#[test]
fn contains_key_returns_false_for_missing_key() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    assert!(!tree.contains_key(&999).unwrap());
}

#[test]
fn contains_key_returns_false_after_delete() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    tree.put(&1, &"val".to_string()).unwrap();
    assert!(tree.contains_key(&1).unwrap());

    tree.delete(&1).unwrap();
    assert!(!tree.contains_key(&1).unwrap());
}

#[test]
fn contains_key_on_empty_tree() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();

    assert!(!tree.contains_key(&0).unwrap());
}

#[test]
fn contains_key_with_many_entries() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 16).unwrap();

    for i in 0..200 {
        tree.put(&i, &format!("v{i}")).unwrap();
    }

    // All inserted keys should be found.
    for i in 0..200 {
        assert!(tree.contains_key(&i).unwrap(), "key {i} should exist");
    }

    // Keys outside the range should not be found.
    for i in 200..210 {
        assert!(!tree.contains_key(&i).unwrap(), "key {i} should not exist");
    }
}

// ---------------------------------------------------------------------------
// rename_tree
// ---------------------------------------------------------------------------

#[test]
fn rename_tree_succeeds() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("old_name", 64).unwrap();
    tree.put(&1, &"val".to_string()).unwrap();

    db.rename_tree("old_name", "new_name").unwrap();

    // Old name is gone.
    assert!(db.open_tree::<u64, String>("old_name").is_err());

    // New name works and data is intact.
    let reopened = db.open_tree::<u64, String>("new_name").unwrap();
    assert_eq!(reopened.get(&1).unwrap().as_deref(), Some("val"));
}

#[test]
fn rename_tree_missing_returns_error() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert!(db.rename_tree("nonexistent", "whatever").is_err());
}

#[test]
fn rename_tree_persists_across_reopen() {
    let dir = TempDir::new().unwrap();

    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, String>("alpha", 64)
            .unwrap()
            .put(&1, &"one".to_string())
            .unwrap();
        db.rename_tree("alpha", "beta").unwrap();
        db.close().unwrap();
    }

    {
        let db = Db::open(dir.path()).unwrap();
        assert!(db.open_tree::<u64, String>("alpha").is_err());
        let tree = db.open_tree::<u64, String>("beta").unwrap();
        assert_eq!(tree.get(&1).unwrap().as_deref(), Some("one"));
    }
}

// ---------------------------------------------------------------------------
// drop_tree
// ---------------------------------------------------------------------------

#[test]
fn drop_tree_removes_from_catalog() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, String>("doomed", 64).unwrap();

    db.drop_tree("doomed").unwrap();
    assert!(
        db.open_tree::<u64, String>("doomed").is_err(),
        "dropped tree should not be openable"
    );
}

#[test]
fn drop_tree_missing_returns_error() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert!(db.drop_tree("nonexistent").is_err());
}

#[test]
fn drop_tree_does_not_affect_other_trees() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let keep = db.create_tree::<u64, String>("keep", 64).unwrap();
    db.create_tree::<u64, String>("remove", 64).unwrap();

    keep.put(&1, &"safe".to_string()).unwrap();
    db.drop_tree("remove").unwrap();

    assert_eq!(keep.get(&1).unwrap().as_deref(), Some("safe"));
}

#[test]
fn recreate_after_drop() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();

    let tree = db.create_tree::<u64, String>("ephemeral", 64).unwrap();
    tree.put(&1, &"first".to_string()).unwrap();
    drop(tree);

    db.drop_tree("ephemeral").unwrap();

    let tree2 = db.create_tree::<u64, String>("ephemeral", 64).unwrap();
    assert!(
        tree2.is_empty().unwrap(),
        "recreated tree should start empty"
    );
}

#[test]
fn drop_tree_persists_across_reopen() {
    let dir = TempDir::new().unwrap();

    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, String>("temp", 64).unwrap();
        db.drop_tree("temp").unwrap();
        db.close().unwrap();
    }

    {
        let db = Db::open(dir.path()).unwrap();
        assert!(
            db.open_tree::<u64, String>("temp").is_err(),
            "dropped tree should not survive reopen"
        );
    }
}

#[test]
fn drop_tree_frees_pages() {
    let dir = TempDir::new().unwrap();

    // Create a tree using a batch transaction so COW debris is minimal.
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("big", 8).unwrap();
    {
        let mut txn = tree.txn();
        for i in 0u64..100 {
            txn.insert(&i, &format!("val-{i}"));
        }
        txn.commit().unwrap();
    }
    drop(tree);

    // Record file size before drop.
    let size_before = std::fs::metadata(dir.path().join("data.db")).unwrap().len();

    db.drop_tree("big").unwrap();

    // Create a new tree and insert the same data via a batch.
    let tree2 = db.create_tree::<u64, String>("big2", 8).unwrap();
    {
        let mut txn = tree2.txn();
        for i in 0u64..100 {
            txn.insert(&i, &format!("val-{i}"));
        }
        txn.commit().unwrap();
    }

    let size_after = std::fs::metadata(dir.path().join("data.db")).unwrap().len();

    // With page freeing, the second tree reuses freed pages. The file
    // should not grow significantly beyond the pre-drop size.
    assert!(
        size_after <= size_before + 4096 * 3,
        "file should barely grow after drop+recreate \
         (before={size_before}, after={size_after})"
    );
}

#[test]
fn drop_tree_pages_are_reused() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();

    // Create and drop a tree twice using batch transactions.
    for round in 0..2 {
        let tree = db
            .create_tree::<u64, String>(&format!("tree_{round}"), 8)
            .unwrap();
        {
            let mut txn = tree.txn();
            for i in 0u64..50 {
                txn.insert(&i, &format!("v{i}"));
            }
            txn.commit().unwrap();
        }
        drop(tree);
        db.drop_tree(&format!("tree_{round}")).unwrap();
    }

    let size_after_two_rounds = std::fs::metadata(dir.path().join("data.db")).unwrap().len();

    // Create a third tree with the same data. Should reuse freed pages.
    let tree = db.create_tree::<u64, String>("final", 8).unwrap();
    {
        let mut txn = tree.txn();
        for i in 0u64..50 {
            txn.insert(&i, &format!("v{i}"));
        }
        txn.commit().unwrap();
    }

    let size_with_one_live = std::fs::metadata(dir.path().join("data.db")).unwrap().len();

    // File should not grow much — the third tree reuses pages from the
    // second dropped tree.
    assert!(
        size_with_one_live <= size_after_two_rounds + 4096 * 3,
        "pages should be reused after drop \
         (after_drops={size_after_two_rounds}, with_live={size_with_one_live})"
    );
}

// ---------------------------------------------------------------------------
// list_trees
// ---------------------------------------------------------------------------

#[test]
fn list_trees_empty_database() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert!(db.list_trees().is_empty());
}

#[test]
fn list_trees_returns_created_trees() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, String>("aaa", 64).unwrap();
    db.create_tree::<u64, String>("bbb", 64).unwrap();
    db.create_tree::<u64, String>("ccc", 64).unwrap();

    let mut names = db.list_trees();
    names.sort();
    assert_eq!(names, vec!["aaa", "bbb", "ccc"]);
}

#[test]
fn list_trees_reflects_rename_and_drop() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create_tree::<u64, String>("one", 64).unwrap();
    db.create_tree::<u64, String>("two", 64).unwrap();

    db.rename_tree("one", "uno").unwrap();
    db.drop_tree("two").unwrap();

    let names = db.list_trees();
    assert_eq!(names, vec!["uno"]);
}

// ---------------------------------------------------------------------------
// format_version
// ---------------------------------------------------------------------------

/// A database whose superblock records another page size is refused on open
/// (its pages would be misread), with a valid CRC so the size check itself
/// is what rejects it; restoring the size makes it open again.
#[test]
fn open_rejects_a_different_page_size() {
    use crate::database::superblock::Superblock;
    use std::os::unix::fs::FileExt;
    use zerocopy::AsBytes;

    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, u64>("t", 64)
            .unwrap()
            .put(&1, &1)
            .unwrap();
    }
    let rewrite_page_size = |page_size: u64| {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.path().join("data.db"))
            .unwrap();
        let mut buf = [0u8; std::mem::size_of::<Superblock>()];
        file.read_exact_at(&mut buf, 0).unwrap();
        let mut sb = *Superblock::from_bytes(&buf).unwrap();
        sb.page_size = page_size;
        file.write_all_at(sb.with_crc().as_bytes(), 0).unwrap();
    };

    rewrite_page_size(8192);
    let err = Db::open(dir.path()).err().expect("page size mismatch");
    assert!(
        matches!(&err, ApiError::IncompatibleFormat(m) if m.contains("page size is 8192")),
        "{err:?}"
    );

    rewrite_page_size(4096);
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(
        db.tree::<u64, u64>("t", 64).unwrap().get(&1).unwrap(),
        Some(1)
    );
}

/// An unknown incompatible-feature bit refuses the open and names the bit;
/// an unknown compatible-feature bit is ignored. Both superblocks carry a
/// valid CRC, so the flag check itself decides.
#[test]
fn open_checks_format_feature_flags() {
    use crate::database::superblock::Superblock;
    use std::os::unix::fs::FileExt;
    use zerocopy::AsBytes;

    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, u64>("t", 64)
            .unwrap()
            .put(&1, &1)
            .unwrap();
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join("data.db"))
        .unwrap();
    let mut buf = [0u8; std::mem::size_of::<Superblock>()];
    file.read_exact_at(&mut buf, 0).unwrap();
    let good = *Superblock::from_bytes(&buf).unwrap();
    assert_eq!((good.compat_flags, good.incompat_flags), (0, 0));

    let mut sb = good;
    sb.incompat_flags = 1 << 63;
    file.write_all_at(sb.with_crc().as_bytes(), 0).unwrap();
    let err = Db::open(dir.path()).map(|_| ()).unwrap_err();
    assert!(
        matches!(&err, ApiError::IncompatibleFormat(m) if m.contains("0x8000000000000000")),
        "{err:?}"
    );

    let mut sb = good;
    sb.compat_flags = 1 << 63;
    file.write_all_at(sb.with_crc().as_bytes(), 0).unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(
        db.tree::<u64, u64>("t", 64).unwrap().get(&1).unwrap(),
        Some(1)
    );
}

#[test]
fn format_version_returns_superblock_version() {
    use crate::database::superblock::SUPERBLOCK_VERSION;

    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.format_version(), SUPERBLOCK_VERSION);
}

// ---------------------------------------------------------------------------
// Crash recovery: page allocator state after an unclean shutdown
// ---------------------------------------------------------------------------

/// Runs `f` on a helper thread and fails the test if it has not finished
/// within `secs` seconds. Allocator corruption tends to surface as a tree
/// walk that never terminates rather than as an error, so without a deadline
/// the regression would hang the suite instead of failing it.
fn with_deadline<F>(secs: u64, f: F)
where
    F: FnOnce() + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    match rx.recv_timeout(std::time::Duration::from_secs(secs)) {
        Ok(()) => handle.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            // The closure panicked; re-raise its panic.
            if let Err(e) = handle.join() {
                std::panic::resume_unwind(e);
            }
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("operation did not finish within {secs}s (likely a corrupt tree)")
        }
    }
}

/// Opens `dir`, fills tree `t` with keys `0..n` as `old-{i}`, then drops the
/// handles without a clean close.
fn fill_then_crash(dir: &std::path::Path, n: u64) {
    let db = Db::open(dir).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    for i in 0..n {
        tree.put(&i, &format!("old-{i}")).unwrap();
    }
    drop(tree);
    db.simulate_crash();
}

#[test]
fn writes_after_unclean_shutdown_do_not_overwrite_live_pages() {
    let dir = TempDir::new().unwrap();
    fill_then_crash(dir.path(), 2000);
    assert!(
        !dir.path().join("freelist.snapshot").exists(),
        "a simulated crash must not write the freelist snapshot"
    );

    let path = dir.path().to_path_buf();
    with_deadline(30, move || {
        let db = Db::open(&path).unwrap();
        let tree = db.open_tree::<u64, String>("t").unwrap();
        // Enough new writes to exhaust any dead pages a restarted allocator
        // could reuse harmlessly, so live pages would be hit next.
        for i in 10_000..10_500u64 {
            tree.put(&i, &format!("new-{i}")).unwrap();
        }
        for i in 0..2000u64 {
            assert_eq!(
                tree.get(&i).unwrap().as_deref(),
                Some(format!("old-{i}").as_str()),
                "key {i} written before the crash must survive"
            );
        }
        for i in 10_000..10_500u64 {
            assert_eq!(
                tree.get(&i).unwrap().as_deref(),
                Some(format!("new-{i}").as_str()),
            );
        }
        let all: Vec<_> = tree
            .range_from(&0)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            all.len(),
            2500,
            "a full scan must see every key exactly once"
        );
    });
}

/// Reopens `dir` after a crash, writes `extra` new keys, and checks that every
/// key from `fill_then_crash(dir, n)` and every new key reads back correctly.
fn reopen_write_and_verify(dir: &std::path::Path, n: u64, extra: u64) {
    let path = dir.to_path_buf();
    with_deadline(30, move || {
        let db = Db::open(&path).unwrap();
        let tree = db.open_tree::<u64, String>("t").unwrap();
        for i in 0..extra {
            tree.put(&(100_000 + i), &format!("new-{i}")).unwrap();
        }
        for i in 0..n {
            assert_eq!(
                tree.get(&i).unwrap().as_deref(),
                Some(format!("old-{i}").as_str()),
                "key {i} written before the crash must survive"
            );
        }
        for i in 0..extra {
            assert_eq!(
                tree.get(&(100_000 + i)).unwrap().as_deref(),
                Some(format!("new-{i}").as_str()),
            );
        }
        drop(tree);
        db.close().unwrap();
    });
}

#[test]
fn snapshot_is_deleted_on_open() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, String>("t", 64).unwrap();
        db.close().unwrap();
    }
    let snapshot = dir.path().join("freelist.snapshot");
    assert!(snapshot.exists(), "a clean close writes the snapshot");
    let db = Db::open(dir.path()).unwrap();
    assert!(
        !snapshot.exists(),
        "open must consume the snapshot so a later crash cannot leave a stale one"
    );
    drop(db);
}

#[test]
fn crash_after_a_clean_close_does_not_reuse_live_pages() {
    // Session 1 closes cleanly and writes a snapshot. Session 2 writes more,
    // then crashes. A snapshot left over from session 1 would describe pages
    // that session 2 has since put to use.
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.create_tree::<u64, String>("t", 64).unwrap();
        for i in 0..1000u64 {
            tree.put(&i, &format!("old-{i}")).unwrap();
        }
        drop(tree);
        db.close().unwrap();
    }
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.open_tree::<u64, String>("t").unwrap();
        for i in 1000..2000u64 {
            tree.put(&i, &format!("old-{i}")).unwrap();
        }
        drop(tree);
        db.simulate_crash();
    }
    reopen_write_and_verify(dir.path(), 2000, 500);
}

/// Damages snapshot bytes in place.
type Damage = fn(&mut Vec<u8>);

#[test]
fn corrupt_snapshot_falls_back_to_rebuild() {
    // Each case damages a valid snapshot the way a crash or bad disk might.
    let cases: [(&str, Damage); 4] = [
        ("truncated", |b| {
            let len = b.len();
            b.truncate(len - 4);
        }),
        ("zero-filled", |b| b.iter_mut().for_each(|x| *x = 0)),
        ("id bytes zeroed", |b| {
            let len = b.len();
            b[len - 8..].iter_mut().for_each(|x| *x = 0);
        }),
        ("trailing garbage", |b| b.extend_from_slice(&[0xAB; 8])),
    ];
    for (name, damage) in cases {
        let dir = TempDir::new().unwrap();
        {
            let db = Db::open(dir.path()).unwrap();
            let tree = db.create_tree::<u64, String>("t", 64).unwrap();
            for i in 0..1000u64 {
                tree.put(&i, &format!("old-{i}")).unwrap();
            }
            // Fill and drop a second tree so the freelist is non-empty at
            // close (dropping a tree frees all of its pages).
            let scratch = db.create_tree::<u64, String>("scratch", 64).unwrap();
            for i in 0..1000u64 {
                scratch.put(&i, &format!("s-{i}")).unwrap();
            }
            drop((tree, scratch));
            db.drop_tree("scratch").unwrap();
            db.close().unwrap();
        }
        let snapshot = dir.path().join("freelist.snapshot");
        let mut bytes = std::fs::read(&snapshot).unwrap();
        assert!(
            bytes.len() > 24 + 8,
            "{name}: snapshot should hold page ids"
        );
        damage(&mut bytes);
        std::fs::write(&snapshot, &bytes).unwrap();

        assert!(
            crate::database::superblock::read_freepages_snapshot(&snapshot).is_err(),
            "{name}: damaged snapshot must fail verification"
        );
        reopen_write_and_verify(dir.path(), 1000, 500);
    }
}

#[test]
fn rebuilt_freelist_is_exactly_the_unreachable_pages() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let keep = db.create_tree::<u64, String>("t", 64).unwrap();
        let gone = db.create_tree::<u64, String>("gone", 64).unwrap();
        for i in 0..2000u64 {
            keep.put(&i, &format!("old-{i}")).unwrap();
            gone.put(&i, &format!("gone-{i}")).unwrap();
        }
        for i in 0..500u64 {
            keep.delete(&(i * 4)).unwrap();
        }
        drop((keep, gone));
        // Dropping a tree frees its pages in memory only; the crash loses that.
        db.drop_tree("gone").unwrap();
        db.simulate_crash();
    }

    let db = database::open::<FilePageStorage, _>(dir.path()).unwrap();
    let (high_water, free) = db.allocator_state();
    let live = db.live_pages();
    let free_set: std::collections::HashSet<u64> = free.iter().copied().collect();

    assert_eq!(free.len(), free_set.len(), "no page may be listed twice");
    assert!(
        free_set.is_disjoint(&live),
        "a live page is on the freelist"
    );
    let first_allocatable = 16;
    let accounted: std::collections::HashSet<u64> = live.union(&free_set).copied().collect();
    let expected: std::collections::HashSet<u64> = (first_allocatable..high_water).collect();
    assert_eq!(
        accounted, expected,
        "every page below the high-water mark must be either live or free"
    );
    // Mostly the dropped tree and the pages freed in memory before the crash.
    // (Before roots were reclaimed, leaked roots added about one per commit.)
    assert!(
        free.len() > 50,
        "COW garbage and the dropped tree should yield many free pages, got {}",
        free.len()
    );
}

/// Crashes a populated database, then overwrites one page of tree `t` with
/// `fill`. Returns the damaged page id.
fn crash_and_damage_root(dir: &std::path::Path, fill: u8) -> u64 {
    use std::os::unix::fs::FileExt;
    fill_then_crash(dir, 2000);
    let root = {
        let db = database::open::<FilePageStorage, _>(dir).unwrap();
        // Leave no snapshot, as after a crash, so the next open rebuilds the
        // freelist and walks the damaged tree.
        db.skip_snapshot_on_drop();
        db.committed_root("t")
    };
    let data_file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("data.db"))
        .unwrap();
    data_file
        .write_all_at(
            &[fill; crate::layout::PAGE_SIZE],
            root * crate::layout::PAGE_SIZE as u64,
        )
        .unwrap();
    data_file.sync_all().unwrap();
    root
}

#[test]
fn open_fails_when_a_tree_cannot_be_walked_during_rebuild() {
    // 0xFF yields an undecodable node; zeros decode as an internal node whose
    // child pointer (page 0) is out of range. Both must be reported, not
    // papered over.
    for fill in [0xFF, 0x00] {
        let dir = TempDir::new().unwrap();
        crash_and_damage_root(dir.path(), fill);

        match database::open::<FilePageStorage, _>(dir.path()) {
            Err(DatabaseError::Corruption(msg)) => {
                assert!(
                    msg.contains("tree t"),
                    "fill {fill:#x}: error should name the tree: {msg}"
                );
            }
            Err(other) => panic!("fill {fill:#x}: expected a corruption error, got {other:?}"),
            Ok(_) => panic!("fill {fill:#x}: open must fail when a tree cannot be walked"),
        }
        assert!(
            Db::open(dir.path()).is_err(),
            "fill {fill:#x}: the API open must fail too"
        );
    }
}

// ---------------------------------------------------------------------------
// Lifecycle: the database closes when its last handle is dropped
// ---------------------------------------------------------------------------

fn snapshot_exists(dir: &std::path::Path) -> bool {
    dir.join("freelist.snapshot").exists()
}

#[test]
fn trees_keep_the_database_open_after_the_db_handle_is_dropped() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    tree.put(&1, &"one".to_string()).unwrap();
    let mut staged = tree.txn();
    staged.insert(&2, &"two".to_string());
    drop(db);

    tree.put(&3, &"three".to_string()).unwrap();
    staged.commit().unwrap();
    assert_eq!(tree.get(&1).unwrap().as_deref(), Some("one"));
    assert!(tree.contains_key(&2).unwrap());
    assert_eq!(tree.range_from(&0).unwrap().count(), 3);
    assert!(!snapshot_exists(dir.path()), "the database is still open");

    drop(tree);
    assert!(
        snapshot_exists(dir.path()),
        "the last handle closes the database"
    );
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.open_tree::<u64, String>("t").unwrap().len().unwrap(), 3);
}

#[test]
fn writes_after_the_db_is_dropped_are_in_the_snapshot() {
    // The snapshot is written only when the last handle goes, so no write can
    // follow it: a handle that keeps writing after `Db` is dropped cannot make
    // it stale.
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.create_tree::<u64, String>("t", 64).unwrap();
        let scratch = db.create_tree::<u64, String>("scratch", 64).unwrap();
        for i in 0..1000u64 {
            tree.put(&i, &format!("old-{i}")).unwrap();
            scratch.put(&i, &format!("s-{i}")).unwrap();
        }
        drop(scratch);
        db.drop_tree("scratch").unwrap(); // many free pages for later writes
        drop(db);
        for i in 1000..2000u64 {
            tree.put(&i, &format!("old-{i}")).unwrap();
        }
    }
    assert!(snapshot_exists(dir.path()));
    reopen_write_and_verify(dir.path(), 2000, 500);
}

#[test]
fn close_reports_in_use_while_other_handles_are_alive() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    assert!(matches!(db.close(), Err(crate::api::ApiError::InUse)));

    tree.put(&1, &"one".to_string()).unwrap();
    assert!(!snapshot_exists(dir.path()));
    drop(tree);
    assert!(snapshot_exists(dir.path()));
    assert!(Db::open(dir.path()).is_ok());
}

#[test]
fn close_as_the_last_handle_writes_the_snapshot_and_unlocks() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    tree.put(&1, &"one".to_string()).unwrap();
    drop(tree);
    db.close().unwrap();
    assert!(snapshot_exists(dir.path()));
    assert!(
        Db::open(dir.path()).is_ok(),
        "the lock is released by close"
    );
}

#[test]
fn file_lock_is_held_until_the_last_handle_is_dropped() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    drop(db);
    assert!(
        Db::open(dir.path()).is_err(),
        "the database must stay locked while a Tree handle is alive"
    );
    drop(tree);
    assert!(
        Db::open(dir.path()).is_ok(),
        "the lock is released with the last handle"
    );
}

#[test]
fn iterator_keeps_reading_after_the_db_is_dropped() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    for i in 0..500u64 {
        tree.put(&i, &format!("v{i}")).unwrap();
    }
    let iter = tree.range(&0, &500).unwrap();
    drop(db);
    let read: Vec<_> = iter.collect::<Result<_, _>>().unwrap();
    assert_eq!(read.len(), 500);
    assert_eq!(read[499], (499, "v499".to_string()));
}

#[test]
fn dropping_the_db_while_a_writer_runs_keeps_every_acknowledged_write() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = std::sync::Arc::new(db.create_tree::<u64, String>("t", 64).unwrap());
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

    let writer = {
        let (tree, stop) = (std::sync::Arc::clone(&tree), std::sync::Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut acked = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tree.put(&acked, &format!("old-{acked}")).unwrap();
                acked += 1;
            }
            acked
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(30));
    drop(db); // the writer's handle keeps the database open
    std::thread::sleep(std::time::Duration::from_millis(30));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let acked = writer.join().unwrap();
    assert!(acked > 0);
    drop(tree);

    reopen_write_and_verify(dir.path(), acked, 500);
}

// ---------------------------------------------------------------------------
// Re-entrant epoch pins: operations nested inside an open RangeIter on the
// same thread must not unregister the iterator's snapshot
// ---------------------------------------------------------------------------

#[test]
fn iterator_snapshot_survives_same_thread_reads_and_writes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    with_deadline(60, move || {
        let db = Db::open(&path).unwrap();
        let tree = db.create_tree::<u64, String>("t", 16).unwrap();
        for i in 0..3000u64 {
            tree.put(&i, &format!("v{i}")).unwrap();
        }

        let mut expected = 0u64;
        for entry in tree.range(&0, &3000).unwrap() {
            let (k, v) = entry.unwrap();
            // The iterator must keep showing the snapshot it started with.
            assert_eq!(k, expected, "keys must arrive in order, none skipped");
            assert_eq!(
                v,
                format!("v{k}"),
                "key {k}: a value written after the snapshot"
            );
            expected += 1;

            if k % 50 == 0 {
                // A nested read and enough nested commits to trigger
                // reclamation of pages the iterator still needs.
                assert!(tree.get(&0).unwrap().is_some());
                for j in 0..40u64 {
                    tree.put(&(j * 70 % 3000), &format!("new{j}-{k}")).unwrap();
                }
            }
        }
        assert_eq!(expected, 3000, "the iteration must visit every key");
    });
}

#[test]
fn iterator_snapshot_survives_a_lookup_in_another_tree() {
    // All trees share one epoch registry, so a lookup in tree `b` inside a scan
    // of tree `a` is a nested pin. Meanwhile another thread commits to `a`,
    // retiring pages the scan still needs.
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    with_deadline(60, move || {
        let db = Db::open(&path).unwrap();
        let a = std::sync::Arc::new(db.create_tree::<u64, String>("a", 16).unwrap());
        let b = db.create_tree::<u64, String>("b", 16).unwrap();
        for i in 0..3000u64 {
            a.put(&i, &format!("v{i}")).unwrap();
        }
        b.put(&0, &"related".to_string()).unwrap();

        let mut expected = 0u64;
        for entry in a.range(&0, &3000).unwrap() {
            let (k, v) = entry.unwrap();
            assert_eq!(k, expected, "keys must arrive in order, none skipped");
            assert_eq!(
                v,
                format!("v{k}"),
                "key {k}: a value written after the snapshot"
            );
            expected += 1;

            if k % 50 == 0 {
                assert!(b.get(&0).unwrap().is_some());
                let writer = std::sync::Arc::clone(&a);
                std::thread::spawn(move || {
                    for j in 0..40u64 {
                        writer
                            .put(&(j * 70 % 3000), &format!("new{j}-{k}"))
                            .unwrap();
                    }
                })
                .join()
                .unwrap();
            }
        }
        assert_eq!(expected, 3000, "the iteration must visit every key");
    });
}

// ---------------------------------------------------------------------------
// Shared tree handles: every handle to a tree must share one committed root
// ---------------------------------------------------------------------------

#[test]
fn two_handles_to_one_tree_see_and_keep_each_others_writes() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("t", 64).unwrap();
        let b = db.open_tree::<u64, String>("t").unwrap();
        a.put(&1, &"from-a".to_string()).unwrap();
        assert_eq!(
            b.get(&1).unwrap().as_deref(),
            Some("from-a"),
            "b sees a's write"
        );
        b.put(&2, &"from-b".to_string()).unwrap();
        assert_eq!(
            a.get(&2).unwrap().as_deref(),
            Some("from-b"),
            "a sees b's write"
        );
        assert_eq!(a.len().unwrap(), 2);
        drop((a, b));
        db.close().unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    let t = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(
        t.get(&1).unwrap().as_deref(),
        Some("from-a"),
        "a's write survives reopen"
    );
    assert_eq!(
        t.get(&2).unwrap().as_deref(),
        Some("from-b"),
        "b's write survives reopen"
    );
}

#[test]
fn concurrent_writers_with_their_own_handles_lose_nothing() {
    let dir = TempDir::new().unwrap();
    let db = std::sync::Arc::new(Db::open(dir.path()).unwrap());
    db.create_tree::<u64, String>("t", 64).unwrap();
    // Collected so every thread starts before the first join.
    #[allow(clippy::needless_collect)]
    let writers: Vec<_> = (0..4u64)
        .map(|w| {
            let db = std::sync::Arc::clone(&db);
            std::thread::spawn(move || {
                let t = db.open_tree::<u64, String>("t").unwrap(); // own handle
                let mut aborted = 0u64;
                for i in 0..200u64 {
                    // Handles now share one root, so concurrent commits really
                    // conflict; a commit that exhausts its retries reports
                    // TxnAborted and the caller retries it.
                    loop {
                        match t.put(&(w * 1000 + i), &format!("w{w}-{i}")) {
                            Ok(()) => break,
                            Err(crate::api::ApiError::TxnAborted) => aborted += 1,
                            Err(e) => panic!("unexpected error: {e}"),
                        }
                    }
                }
                aborted
            })
        })
        .collect();
    let aborted: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
    println!("commits aborted after exhausting retries: {aborted} of 800 puts");
    let t = db.open_tree::<u64, String>("t").unwrap();
    let all: Vec<_> = t.range_from(&0).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(all.len(), 800, "every write from every handle must survive");
}

#[test]
fn a_dropped_trees_handle_cannot_damage_another_tree() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let doomed = db.create_tree::<u64, String>("doomed", 16).unwrap();
        for i in 0..300u64 {
            doomed.put(&i, &format!("d{i}")).unwrap();
        }
        db.drop_tree("doomed").unwrap();

        // The dropped tree's pages, including its metadata pages, are free
        // now; a new tree's writes reuse them.
        let victim = db.create_tree::<u64, String>("victim", 16).unwrap();
        for i in 0..300u64 {
            victim.put(&i, &format!("v{i}")).unwrap();
        }

        // A surviving handle to the dropped tree must be refused, not write
        // its metadata into pages that now belong to `victim`.
        assert!(is_dropped(&doomed.put(&9999, &"stale".to_string())));
        assert!(is_dropped(&doomed.get(&0)));

        for i in 0..300u64 {
            assert_eq!(
                victim.get(&i).unwrap().as_deref(),
                Some(format!("v{i}").as_str())
            );
        }
        drop((doomed, victim));
        db.close().unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    let victim = db.open_tree::<u64, String>("victim").unwrap();
    let all: Vec<_> = victim
        .range_from(&0)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(all.len(), 300, "victim intact after reopen");
}

fn is_dropped<T: std::fmt::Debug>(r: &Result<T, crate::api::ApiError>) -> bool {
    matches!(r, Err(crate::api::ApiError::TreeDropped))
}

#[test]
fn every_operation_on_a_dropped_tree_fails() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    let other = db.open_tree::<u64, String>("t").unwrap();
    tree.put(&1, &"one".to_string()).unwrap();
    let mut staged = tree.txn();
    staged.insert(&2, &"two".to_string());

    db.drop_tree("t").unwrap();

    for handle in [&tree, &other] {
        assert!(is_dropped(&handle.put(&3, &"three".to_string())));
        assert!(is_dropped(&handle.delete(&1)));
        assert!(is_dropped(&handle.get(&1)));
        assert!(is_dropped(&handle.contains_key(&1)));
        assert!(is_dropped(&handle.range(&0, &10).map(|_| ())));
        assert!(is_dropped(&handle.range_from(&0).map(|_| ())));
    }
    assert!(is_dropped(&staged.commit()));
    assert!(
        db.open_tree::<u64, String>("t").is_err(),
        "the name is gone"
    );
}

#[test]
fn iterator_opened_before_drop_tree_reads_its_snapshot() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    with_deadline(60, move || {
        let db = Db::open(&path).unwrap();
        let doomed = db.create_tree::<u64, String>("doomed", 16).unwrap();
        let other = db.create_tree::<u64, String>("other", 16).unwrap();
        for i in 0..2000u64 {
            doomed.put(&i, &format!("d{i}")).unwrap();
        }
        let mut iter = doomed.range(&0, &2000).unwrap();
        assert_eq!(iter.next().unwrap().unwrap(), (0, "d0".to_string()));

        db.drop_tree("doomed").unwrap();
        // Commits elsewhere reclaim and reuse freed pages; the dropped tree's
        // pages must stay intact while the iterator is open.
        for i in 0..2000u64 {
            other.put(&i, &format!("o{i}")).unwrap();
        }

        let mut expected = 1u64;
        for entry in iter {
            let (k, v) = entry.unwrap();
            assert_eq!((k, v), (expected, format!("d{expected}")));
            expected += 1;
        }
        assert_eq!(expected, 2000, "the iterator reads its whole snapshot");
    });
}

#[test]
fn a_tree_recreated_under_a_dropped_name_is_independent() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let old = db.create_tree::<u64, String>("t", 64).unwrap();
    old.put(&1, &"old".to_string()).unwrap();
    db.drop_tree("t").unwrap();

    let new = db.create_tree::<u64, String>("t", 64).unwrap();
    assert_eq!(new.get(&1).unwrap(), None, "the new tree starts empty");
    new.put(&2, &"new".to_string()).unwrap();
    assert!(is_dropped(&old.get(&2)), "the old handle stays dropped");
    assert_eq!(
        db.open_tree::<u64, String>("t")
            .unwrap()
            .get(&2)
            .unwrap()
            .as_deref(),
        Some("new")
    );
}

#[test]
fn handles_share_a_tree_across_a_rename() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let before = db.create_tree::<u64, String>("old", 64).unwrap();
    db.rename_tree("old", "new").unwrap();
    let after = db.open_tree::<u64, String>("new").unwrap();
    before.put(&1, &"one".to_string()).unwrap();
    assert_eq!(after.get(&1).unwrap().as_deref(), Some("one"));
    after.put(&2, &"two".to_string()).unwrap();
    assert_eq!(before.get(&2).unwrap().as_deref(), Some("two"));
}

// ---------------------------------------------------------------------------
// Fail-stop: a commit that cannot be made durable must not be retried,
// reported as success, or have its published pages freed
// ---------------------------------------------------------------------------

#[test]
fn failed_flush_after_publish_is_reported_and_frees_no_live_page() {
    use crate::bplustree::transaction::WriteTransaction;
    use crate::keyfmt::{KeyFormat, raw::RawFormat};
    use crate::tree_spec::KeyEncodingId;

    let dir = TempDir::new().unwrap();
    let db = database::open::<FilePageStorage, _>(dir.path()).unwrap();
    let meta = db
        .create_tree("t", KeyEncodingId::RawBytes, KeyFormat::Raw(RawFormat), 64)
        .unwrap();
    let tree = db.open_tree(&meta).unwrap().tree;
    for i in 0..100u64 {
        let mut txn = WriteTransaction::new(tree.clone());
        txn.insert(i.to_be_bytes(), b"v");
        txn.commit(&tree).unwrap();
    }

    db.inject_flush_failure();
    let mut txn = WriteTransaction::new(tree.clone());
    txn.insert(b"key", b"value");
    let res = txn.commit(&tree);

    // The new root was published before the flush failed. That is not a lost
    // CAS race: it must be reported, not retried on top of or swallowed.
    assert!(
        res.is_err(),
        "a failed fsync must not look like success or an abort"
    );

    // The published root is live; it must not be queued for reuse.
    let root = tree.get_root_id();
    let queued = tree
        .epoch_mgr()
        .get_deferred_pages()
        .into_values()
        .flatten()
        .any(|page| page == root);
    assert!(!queued, "published root {root} is queued for reclamation");
    db.skip_snapshot_on_drop();
}

fn is_poisoned<T>(r: &Result<T, crate::api::ApiError>) -> bool {
    matches!(r, Err(crate::api::ApiError::Poisoned(_)))
}

#[test]
fn failed_fsync_poisons_every_handle_and_reopen_recovers() {
    let dir = TempDir::new().unwrap();
    let v = "v".to_string();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("a", 64).unwrap();
        let b = db.create_tree::<u64, String>("b", 64).unwrap();
        for i in 0..200u64 {
            a.put(&i, &v).unwrap();
            b.put(&i, &v).unwrap();
        }

        db.inject_flush_failure();
        let err = a.put(&1000, &v).unwrap_err();
        assert!(
            matches!(&err, crate::api::ApiError::Poisoned(c) if c.contains("flushing node pages")),
            "{err:?}"
        );

        // Every operation on every handle now fails, reads included: they
        // would show state that may not be on disk.
        assert!(is_poisoned(&a.get(&1)));
        assert!(is_poisoned(&a.put(&1, &v)));
        assert!(is_poisoned(&b.get(&1)));
        assert!(is_poisoned(&b.delete(&1)));
        assert!(is_poisoned(&b.range(&0, &10).map(|_| ())));
        let mut txn = b.txn();
        txn.insert(&5000, &v);
        assert!(is_poisoned(&txn.commit()));
        assert!(is_poisoned(&db.open_tree::<u64, String>("a")));
        assert!(is_poisoned(&db.create_tree::<u64, String>("c", 64)));
        assert!(is_poisoned(&db.drop_tree("b")));
        assert!(is_poisoned(&db.rename_tree("b", "d")));
        assert!(matches!(db.close(), Err(crate::api::ApiError::InUse)));
    }
    assert!(
        !dir.path().join("freelist.snapshot").exists(),
        "a poisoned database must not write a freelist snapshot"
    );

    // Reopen recovers the last durable state: every acknowledged write, and
    // not the commit whose fsync failed.
    let db = Db::open(dir.path()).unwrap();
    let a = db.open_tree::<u64, String>("a").unwrap();
    let b = db.open_tree::<u64, String>("b").unwrap();
    for i in 0..200u64 {
        assert_eq!(a.get(&i).unwrap().as_deref(), Some("v"));
        assert_eq!(b.get(&i).unwrap().as_deref(), Some("v"));
    }
    assert_eq!(a.get(&1000).unwrap(), None);
    a.put(&1000, &v).unwrap();
    assert_eq!(a.get(&1000).unwrap().as_deref(), Some("v"));
}

/// A failed manifest fsync in `create_tree`, `rename_tree` or `drop_tree`
/// poisons the database like a failed commit, and a reopen recovers. The
/// operation itself may or may not survive: its record was written, and only
/// the sync failed.
#[test]
fn failed_manifest_fsync_poisons_the_database() {
    type Op = fn(&Db) -> Result<(), crate::api::ApiError>;
    let ops: [(&str, Op); 3] = [
        ("create", |db| {
            db.create_tree::<u64, String>("c", 64).map(|_| ())
        }),
        ("rename", |db| db.rename_tree("b", "d")),
        ("drop", |db| db.drop_tree("b")),
    ];
    let v = "v".to_string();
    for (name, op) in ops {
        let dir = TempDir::new().unwrap();
        {
            let db = Db::open(dir.path()).unwrap();
            let a = db.create_tree::<u64, String>("a", 64).unwrap();
            db.create_tree::<u64, String>("b", 64).unwrap();
            for i in 0..100u64 {
                a.put(&i, &v).unwrap();
            }

            db.inject_manifest_failure();
            let err = op(&db).unwrap_err();
            assert!(
                matches!(&err, crate::api::ApiError::Poisoned(c) if c.contains("writing the manifest")),
                "{name}: {err:?}"
            );
            assert!(is_poisoned(&a.get(&1)), "{name}");
            assert!(is_poisoned(&a.put(&1000, &v)), "{name}");
            assert!(is_poisoned(&db.open_tree::<u64, String>("a")), "{name}");
            drop(a);
            assert!(is_poisoned(&db.close()), "{name}");
        }
        assert!(!dir.path().join("freelist.snapshot").exists(), "{name}");

        let db = Db::open(dir.path()).unwrap();
        let a = db.open_tree::<u64, String>("a").unwrap();
        for i in 0..100u64 {
            assert_eq!(a.get(&i).unwrap().as_deref(), Some("v"), "{name}: key {i}");
        }
        a.put(&1000, &v).unwrap();
    }
}

/// `create_tree` flushes the new tree's pages before its manifest record makes
/// the tree durable; a failed flush poisons the database.
#[test]
fn create_tree_flushes_its_pages_before_the_manifest_record() {
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.create_tree::<u64, String>("a", 64).unwrap();
        db.inject_flush_failure();
        let err = db
            .create_tree::<u64, String>("b", 64)
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(&err, crate::api::ApiError::Poisoned(c) if c.contains("flushing a new tree's pages")),
            "{err:?}"
        );
        assert!(is_poisoned(&db.close()));
    }
    // The record was never written.
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.list_trees(), vec!["a".to_string()]);
}

#[test]
fn client_poison_stops_handles_on_other_threads() {
    let dir = TempDir::new().unwrap();
    let v = "v".to_string();
    {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.create_tree::<u64, String>("t", 64).unwrap();
        let writer = std::thread::spawn(move || {
            let mut acknowledged = 0u64;
            for i in 0.. {
                match tree.put(&i, &"v".to_string()) {
                    Ok(()) => acknowledged = i + 1,
                    Err(e) => {
                        assert!(
                            matches!(&e, crate::api::ApiError::Poisoned(c) if c.contains("operator abort")),
                            "{e:?}"
                        );
                        return acknowledged;
                    }
                }
            }
            unreachable!()
        });
        while db.list_trees().is_empty() {}
        std::thread::sleep(std::time::Duration::from_millis(50));

        db.poison("operator abort");
        let acknowledged = writer.join().unwrap();
        assert!(acknowledged > 0);
        assert!(is_poisoned(&db.open_tree::<u64, String>("t")));

        // The writer's handle is gone, so `db` is the last one: it closes
        // without the snapshot.
        assert!(is_poisoned(&db.close()));
        assert!(!dir.path().join("freelist.snapshot").exists());

        let db = Db::open(dir.path()).unwrap();
        let tree = db.open_tree::<u64, String>("t").unwrap();
        for i in 0..acknowledged {
            assert_eq!(tree.get(&i).unwrap().as_deref(), Some("v"), "key {i} lost");
        }
        tree.put(&u64::MAX, &v).unwrap();
    }
}

#[test]
fn close_after_a_poison_writes_no_snapshot() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = db.create_tree::<u64, String>("t", 64).unwrap();
    tree.put(&1, &"v".to_string()).unwrap();
    db.inject_flush_failure();
    assert!(is_poisoned(&tree.put(&2, &"v".to_string())));
    drop(tree);

    // The last handle: it closes, but must not persist a freelist that may
    // list pages the durable root still uses.
    assert!(is_poisoned(&db.close()));
    assert!(!dir.path().join("freelist.snapshot").exists());

    let db = Db::open(dir.path()).unwrap();
    let tree = db.open_tree::<u64, String>("t").unwrap();
    assert_eq!(tree.get(&1).unwrap().as_deref(), Some("v"));
    assert_eq!(tree.get(&2).unwrap(), None);
}

// ---------------------------------------------------------------------------
// Durability ordering of concurrent commits on one tree
// ---------------------------------------------------------------------------

/// T1 publishes txn n and stalls before writing its metadata slot (n % 2).
/// T2 (n+1, other slot) and T3 (n+2, T1's slot) then complete and are
/// acknowledged. When T1 resumes, its older metadata must not replace T3's:
/// after a reopen, every acknowledged commit must be there.
#[test]
fn a_stalled_commit_does_not_overwrite_a_newer_commits_metadata() {
    use crate::bplustree::transaction::WriteTransaction;
    use crate::keyfmt::{KeyFormat, raw::RawFormat};
    use crate::tree_spec::KeyEncodingId;
    use std::sync::{Arc, Condvar, Mutex};

    let dir = TempDir::new().unwrap();
    {
        let db = database::open::<FilePageStorage, _>(dir.path()).unwrap();
        let meta = db
            .create_tree("t", KeyEncodingId::RawBytes, KeyFormat::Raw(RawFormat), 64)
            .unwrap();
        let tree = db.open_tree(&meta).unwrap().tree;
        let put = |key: &[u8]| {
            let mut txn = WriteTransaction::new(tree.clone());
            txn.insert(key, b"v");
            txn.commit(&tree).unwrap();
        };
        put(b"base");

        // Stall the commit with the next txn_id right after its CAS.
        let stalled_txn =
            crate::bplustree::packed_meta::PackedMeta::from_raw(tree.base_word()).txn_id() + 1;
        // (arrived, released)
        let state = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let hook_state = Arc::clone(&state);
        tree.set_after_publish_hook(Some(Arc::new(move |txn| {
            if txn != stalled_txn {
                return;
            }
            let (lock, cv) = &*hook_state;
            let mut s = lock.lock().unwrap();
            s.0 = true;
            cv.notify_all();
            while !s.1 {
                s = cv.wait(s).unwrap();
            }
        })));

        let t1 = {
            let tree = tree.clone();
            std::thread::spawn(move || {
                let mut txn = WriteTransaction::new(tree.clone());
                txn.insert(b"t1", b"v");
                txn.commit(&tree).unwrap();
            })
        };
        {
            let (lock, cv) = &*state;
            let mut s = lock.lock().unwrap();
            while !s.0 {
                s = cv.wait(s).unwrap();
            }
        }

        put(b"t2"); // txn n+1, the other slot
        put(b"t3"); // txn n+2, T1's slot: acknowledged

        {
            let (lock, cv) = &*state;
            lock.lock().unwrap().1 = true;
            cv.notify_all();
        }
        t1.join().unwrap();
        tree.set_after_publish_hook(None);
    }

    let db = Db::open(dir.path()).unwrap();
    let tree = db.open_tree::<Vec<u8>, Vec<u8>>("t").unwrap();
    for key in [&b"base"[..], b"t1", b"t2", b"t3"] {
        assert!(
            tree.get(&key.to_vec()).unwrap().is_some(),
            "acknowledged key {:?} lost after reopen",
            String::from_utf8_lossy(key)
        );
    }
}

/// Pages retired while a reader was pinned stay deferred until a later
/// commit's reclaim pass. If none runs before close, the close must free them
/// into the snapshot: a valid snapshot means the next open does not walk the
/// trees, so they would otherwise never be reused.
#[test]
fn close_frees_pages_still_deferred() {
    let dir = TempDir::new().unwrap();
    let deferred = {
        let db = Db::open(dir.path()).unwrap();
        let tree = db.create_tree::<u64, String>("t", 64).unwrap();
        for k in 0..2_000u64 {
            tree.put(&k, &format!("v{k}")).unwrap();
        }
        {
            // The iterator pins, so pages these puts replace stay deferred.
            let _iter = tree.range_from(&0).unwrap();
            for k in 0..50u64 {
                tree.put(&k, &format!("w{k}")).unwrap();
            }
        }
        let deferred = db.deferred_pages();
        assert!(
            !deferred.is_empty(),
            "a pinned reader must defer replaced pages"
        );
        drop(tree);
        db.close().unwrap();
        deferred
    };

    let db = database::open::<FilePageStorage, _>(dir.path()).unwrap();
    let (_, free) = db.allocator_state();
    let free: std::collections::HashSet<u64> = free.into_iter().collect();
    let live = db.live_pages();
    for page in &deferred {
        assert!(
            free.contains(page),
            "deferred page {page} missing from the freelist"
        );
        assert!(!live.contains(page), "deferred page {page} is live");
    }
}

/// Reopens `dir` from its freelist snapshot and checks that every page below
/// the high-water mark is exactly one of live (reachable or a metadata page)
/// or free. A leaked page is neither; a page freed twice is listed twice or
/// is also live.
fn assert_every_page_accounted(dir: &std::path::Path, phase: &str) {
    assert!(
        dir.join("freelist.snapshot").exists(),
        "{phase}: expected a clean close"
    );
    let db = database::open::<FilePageStorage, _>(dir).unwrap();
    let (high_water, free) = db.allocator_state();
    let live = db.live_pages();
    let free_set: std::collections::HashSet<u64> = free.iter().copied().collect();
    assert_eq!(free.len(), free_set.len(), "{phase}: a page is free twice");
    let both: Vec<_> = free_set.intersection(&live).collect();
    assert!(
        both.is_empty(),
        "{phase}: live pages on the freelist: {both:?}"
    );
    let first_allocatable = 16;
    let mut leaked: Vec<u64> = (first_allocatable..high_water)
        .filter(|p| !live.contains(p) && !free_set.contains(p))
        .collect();
    leaked.sort_unstable();
    assert!(
        leaked.is_empty(),
        "{phase}: {} of {} pages leaked, first {:?}",
        leaked.len(),
        high_water - first_allocatable,
        &leaked[..leaked.len().min(10)]
    );
}

/// Every path that replaces the root must retire the old one: a root leaf
/// rewritten, a root leaf split, an internal root copied or split, a root
/// staged earlier in the same transaction, and a root collapse.
#[test]
fn clean_close_accounts_for_every_page() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let open = || Db::open(path).unwrap();

    // Height 1: the root is a leaf, rewritten by every put and delete.
    {
        let db = open();
        let t = db.create_tree::<u64, String>("t", 4).unwrap();
        for k in 0..3u64 {
            t.put(&k, &format!("v{k}")).unwrap();
            t.put(&k, &format!("w{k}")).unwrap();
        }
        t.delete(&0).unwrap();
        assert_eq!(t.height(), 1);
    }
    assert_every_page_accounted(path, "root leaf");

    // Order 4 grows the tree to several levels: root leaf split, internal root
    // copies, and internal root splits.
    {
        let db = open();
        let t = db.open_tree::<u64, String>("t").unwrap();
        for k in 0..3_000u64 {
            t.put(&k, &format!("v{k}")).unwrap();
        }
        for k in (0..3_000u64).step_by(7) {
            t.put(&k, &format!("{k:>100}")).unwrap();
        }
        assert!(t.height() >= 5, "height {}", t.height());
    }
    assert_every_page_accounted(path, "growth");

    // One transaction: later ops rewrite or split a root staged by earlier ones.
    {
        let db = open();
        let t = db.open_tree::<u64, String>("t").unwrap();
        let mut txn = t.txn();
        for k in 10_000..12_000u64 {
            txn.insert(&k, &format!("x{k}"));
        }
        txn.commit().unwrap();
        let fresh = db.create_tree::<u64, String>("fresh", 4).unwrap();
        let mut txn = fresh.txn();
        for k in 0..500u64 {
            txn.insert(&k, &format!("y{k}"));
        }
        txn.commit().unwrap();
        assert!(fresh.height() >= 3);
    }
    assert_every_page_accounted(path, "multi-op transactions");

    // Deleting everything collapses the root level by level.
    {
        let db = open();
        let t = db.open_tree::<u64, String>("t").unwrap();
        let keys: Vec<u64> = (0..3_000u64).chain(10_000..12_000).collect();
        for k in &keys {
            t.delete(k).unwrap();
        }
        assert!(t.is_empty().unwrap());
        assert_eq!(t.height(), 1);
    }
    assert_every_page_accounted(path, "root collapse");

    // The emptied tree still has a root (an empty leaf) and grows again from it.
    {
        let db = open();
        let t = db.open_tree::<u64, String>("t").unwrap();
        assert!(t.is_empty().unwrap());
        assert_eq!(t.get(&1).unwrap(), None);
        for k in 0..200u64 {
            t.put(&k, &format!("z{k}")).unwrap();
        }
        assert_eq!(t.len().unwrap(), 200);
        assert_eq!(t.get(&199).unwrap().as_deref(), Some("z199"));
    }
    assert_every_page_accounted(path, "refill after empty");

    // Concurrent writers on one tree: commits that lose the CAS are retried.
    {
        let db = open();
        let t = std::sync::Arc::new(db.create_tree::<u64, String>("c", 8).unwrap());
        let hs: Vec<_> = (0..4u64)
            .map(|w| {
                let t = t.clone();
                std::thread::spawn(move || {
                    for k in w * 300..(w + 1) * 300 {
                        loop {
                            match t.put(&k, &format!("c{k}")) {
                                Ok(()) => break,
                                Err(crate::api::ApiError::TxnAborted) => {} // retry
                                Err(e) => panic!("{e}"),
                            }
                        }
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(t.len().unwrap(), 1_200);
        for k in 0..1_200u64 {
            assert_eq!(t.get(&k).unwrap(), Some(format!("c{k}")), "key {k}");
        }
    }
    assert_every_page_accounted(path, "concurrent writers");
}

/// Rewriting the same keys must reuse pages, not grow the file: each commit
/// retires as many pages as it writes, the root included.
#[test]
fn steady_updates_keep_file_size_bounded() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let big = db.create_tree::<u64, String>("big", 64).unwrap();
    let tiny = db.create_tree::<u64, String>("tiny", 64).unwrap();
    let file_len = || std::fs::metadata(dir.path().join("data.db")).unwrap().len();
    let round = |r: u64| {
        for k in 0..1_000u64 {
            big.put(&k, &format!("r{r}-{k}")).unwrap();
        }
        // Height 1: every put rewrites the root leaf.
        for k in 0..5u64 {
            tiny.put(&k, &format!("r{r}-{k}")).unwrap();
        }
    };
    round(0);
    round(1);
    let warm = file_len();
    for r in 2..6 {
        round(r);
    }
    let grown = (file_len() - warm) / crate::layout::PAGE_SIZE as u64;
    // Before the fix: about 4,000 pages (one leaked root per commit).
    assert!(
        grown <= 8,
        "file grew by {grown} pages over 4 rounds of updates"
    );
}

/// A crash leaves no freelist snapshot, so open rebuilds the freelist by
/// walking the trees. A tree whose metadata is unreadable must not be walked
/// from the manifest's initial root: commits have freed that page, and
/// another tree may now use it.
#[test]
fn crash_with_unreadable_metadata_opens_and_keeps_other_trees() {
    use std::os::unix::fs::FileExt;
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("a", 8).unwrap();
        let b = db.create_tree::<u64, String>("b", 8).unwrap();
        for k in 0..500u64 {
            a.put(&k, &format!("a{k}")).unwrap();
            b.put(&k, &format!("b{k}")).unwrap();
        }
    }
    // Both slots: with one bad, the tree opens from the other.
    let slots: [u64; 2] = {
        let db = database::open::<FilePageStorage, _>(dir.path()).unwrap();
        db.skip_snapshot_on_drop();
        db.meta_pages("a").into()
    };
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("data.db"))
        .unwrap();
    for slot in slots {
        file.write_all_at(&[0xAB; 64], slot * crate::layout::PAGE_SIZE as u64)
            .unwrap();
    }
    drop(file);

    let db = Db::open(dir.path()).unwrap();
    assert!(db.open_tree::<u64, String>("a").is_err());
    // Writes allocate from the rebuilt freelist; none may land on b's pages.
    let b = db.open_tree::<u64, String>("b").unwrap();
    for k in 0..500u64 {
        b.put(&(k + 1_000), &"new".to_string()).unwrap();
    }
    let c = db.create_tree::<u64, String>("c", 8).unwrap();
    for k in 0..500u64 {
        c.put(&k, &format!("c{k}")).unwrap();
    }
    for k in 0..500u64 {
        assert_eq!(b.get(&k).unwrap(), Some(format!("b{k}")), "b key {k}");
        assert_eq!(c.get(&k).unwrap(), Some(format!("c{k}")), "c key {k}");
    }
}

/// With unreadable metadata, `drop_tree` cannot know the tree's committed root.
/// The catalog's root is from the last open (or the manifest's initial root),
/// long replaced, and its pages may now belong to other trees: freeing from it
/// would corrupt them. The drop must be refused with nothing changed.
#[test]
fn drop_tree_with_unreadable_metadata_is_refused() {
    use std::os::unix::fs::FileExt;
    let dir = TempDir::new().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        let a = db.create_tree::<u64, String>("a", 8).unwrap();
        let b = db.create_tree::<u64, String>("b", 8).unwrap();
        for k in 0..500u64 {
            a.put(&k, &format!("a{k}")).unwrap();
            b.put(&k, &format!("b{k}")).unwrap();
        }
    }
    // Reopen from the snapshot (no tree walk), then damage both slots of `a`
    // (with one bad, the tree opens from the other).
    let slots: [u64; 2] = database::open::<FilePageStorage, _>(dir.path())
        .unwrap()
        .meta_pages("a")
        .into();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("data.db"))
        .unwrap();
    for slot in slots {
        file.write_all_at(&[0xAB; 64], slot * crate::layout::PAGE_SIZE as u64)
            .unwrap();
    }
    drop(file);

    let db = Db::open(dir.path()).unwrap();
    match db.drop_tree("a") {
        Err(ApiError::Corruption(msg)) => {
            assert!(msg.contains("unreadable metadata"), "{msg}");
        }
        other => panic!("expected the drop to be refused, got {other:?}"),
    }
    assert!(
        db.list_trees().contains(&"a".to_string()),
        "a must still exist"
    );

    let b = db.open_tree::<u64, String>("b").unwrap();
    for k in 0..500u64 {
        b.put(&(k + 1_000), &"new".to_string()).unwrap();
    }
    for k in 0..500u64 {
        assert_eq!(b.get(&k).unwrap(), Some(format!("b{k}")), "b key {k}");
    }
}

// ---------------------------------------------------------------------------
// Thread safety
// ---------------------------------------------------------------------------

/// The handles must stay `Send` (and `Db`/`Tree` `Sync`): async code holds a
/// `RangeIter` across `.await` in `tokio::spawn`, which requires a `Send`
/// future. Fails to compile if a change (e.g. a thread-bound epoch guard)
/// breaks it. Part of the public API; see ARCHITECTURE, *Epoch-based reclamation*.
#[test]
fn handles_are_send_and_sync() {
    use crate::api::{RangeIter, Tree, WriteTxn};
    fn send<T: Send>() {}
    fn sync<T: Sync>() {}
    send::<Db>();
    sync::<Db>();
    send::<Tree<u64, String>>();
    sync::<Tree<u64, String>>();
    send::<RangeIter<'static, u64, String>>();
    send::<WriteTxn<'static, u64, String>>();
    // Errors cross threads too, e.g. into `anyhow` or a task's result.
    send::<ApiError>();
    sync::<ApiError>();
}

/// A spawned task streams a scan, suspending at an `.await` after every entry,
/// so the multi-thread scheduler can resume it, and finally drop the iterator,
/// on another worker than the one that pinned. Halfway through, it waits while
/// another task commits overwrites and inserts. The scan must see exactly its
/// snapshot, and its pin must be released wherever it is dropped: afterwards a
/// commit with no reader pinned frees every deferred page.
#[test]
fn range_iter_streams_across_await_on_multi_thread_runtime() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let tree = Arc::new(db.create_tree::<u64, String>("t", 16).unwrap());
    let mut txn = tree.txn();
    for k in 0..2_000u64 {
        txn.insert(&k, &format!("v{k}"));
    }
    txn.commit().unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    // Set once the scan's snapshot is fixed, so every write comes after it.
    let pinned = Arc::new(AtomicBool::new(false));
    // Plays the slow client: the scan stalls halfway, like a handler whose
    // socket buffer is full, until the writer has committed. This forces the
    // commits to happen while the scan is open and pinned.
    let client_ready = Arc::new(AtomicBool::new(false));

    let scan = rt.spawn({
        let (tree, pinned, client_ready) = (
            Arc::clone(&tree),
            Arc::clone(&pinned),
            Arc::clone(&client_ready),
        );
        async move {
            let mut seen = Vec::new();
            let iter = tree.range_from(&0).unwrap(); // the snapshot is fixed here
            pinned.store(true, Ordering::Release);
            for item in iter {
                seen.push(item.unwrap());
                if seen.len() == 1_000 {
                    // The client stops reading until the writes are done.
                    while !client_ready.load(Ordering::Acquire) {
                        tokio::task::yield_now().await;
                    }
                }
                tokio::task::yield_now().await; // may resume on another worker
            }
            seen
        }
    });
    let writer = rt.spawn({
        let (tree, pinned, client_ready) = (
            Arc::clone(&tree),
            Arc::clone(&pinned),
            Arc::clone(&client_ready),
        );
        async move {
            while !pinned.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
            for k in 0..200u64 {
                tree.put(&k, &format!("w{k}")).unwrap(); // overwrite
                tree.put(&(k + 10_000), &"new".to_string()).unwrap(); // insert
                tokio::task::yield_now().await;
            }
            client_ready.store(true, Ordering::Release);
        }
    });
    let seen = rt.block_on(scan).unwrap();
    rt.block_on(writer).unwrap();

    let expected: Vec<(u64, String)> = (0..2_000u64).map(|k| (k, format!("v{k}"))).collect();
    assert_eq!(seen, expected, "the scan sees exactly its snapshot");

    tree.put(&0, &"after".to_string()).unwrap();
    assert!(
        db.deferred_pages().is_empty(),
        "the scan's pin is released, wherever the iterator was dropped"
    );
}
