//! Write transaction for the B+ tree with optimistic concurrency control.

use crate::bplustree::packed_meta::PackedMeta;
use crate::bplustree::tree::{
    BaseVersion, CommitError, SharedBPlusTree, StagedMetadata, TransactionTracker, TreeError,
};
use crate::storage::{NodeStorage, PageStorage};

/// A single buffered write operation.
enum WriteOp<K, V> {
    Insert(K, V),
    Delete(K),
}

impl<K: AsRef<[u8]>, V> WriteOp<K, V> {
    fn key(&self) -> &[u8] {
        match self {
            Self::Insert(k, _) | Self::Delete(k) => k.as_ref(),
        }
    }
}

/// Indicates whether a transaction committed successfully or was aborted.
pub enum TxnStatus {
    /// Transaction was committed. `deleted` counts the staged deletes whose
    /// key was present; a delete of an absent key changes nothing.
    Committed { deleted: usize },
    /// Transaction was aborted after exceeding the maximum retry count.
    Aborted,
}

/// Maximum number of CAS retries before aborting a transaction.
pub const MAX_COMMIT_RETRIES: usize = 10;

/// Buffers a set of writes and commits them atomically via optimistic CAS.
///
/// The transaction holds no snapshot between creation and commit: each commit
/// attempt pins the epoch, then loads the base word and walks the root it names.
/// A root read before the pin is unprotected, and its pages may already have
/// been freed and reused by the time the attempt walks them.
pub struct WriteTransaction {
    /// Buffered write operations, sorted by key for efficient replay during commit.
    changes: Vec<WriteOp<Vec<u8>, Vec<u8>>>,
}

impl WriteTransaction {
    /// Creates an empty transaction on `tree`. Its operations are applied to
    /// the tree's committed state at commit time.
    pub fn new<S, P>(_tree: SharedBPlusTree<S, P>) -> Self
    where
        S: NodeStorage + Send + Sync + 'static,
        P: PageStorage + Send + Sync + 'static,
    {
        Self {
            changes: Vec::new(),
        }
    }
    /// Buffers an insert of the given key-value pair, maintaining sorted key order.
    pub fn insert<K: AsRef<[u8]>, V: AsRef<[u8]>>(&mut self, key: K, value: V) {
        let k = key.as_ref().to_vec();
        let pos = self.changes.partition_point(|op| op.key() <= k.as_slice());
        self.changes
            .insert(pos, WriteOp::Insert(k, value.as_ref().to_vec()));
    }

    /// Buffers a delete of the given key, maintaining sorted key order.
    pub fn delete<K: AsRef<[u8]>>(&mut self, key: K) {
        let k = key.as_ref().to_vec();
        let pos = self.changes.partition_point(|op| op.key() <= k.as_slice());
        self.changes.insert(pos, WriteOp::Delete(k));
    }

    /// Replays buffered operations and attempts to commit via CAS, retrying on conflicts.
    pub fn commit<S, P>(&mut self, tree: &SharedBPlusTree<S, P>) -> Result<TxnStatus, TreeError>
    where
        S: NodeStorage + Send + Sync + 'static,
        P: PageStorage + Send + Sync + 'static,
    {
        let mut staged_nodes: Vec<u64> = Vec::new();
        let mut reclaimed_nodes_local: Vec<u64> = Vec::new();
        for _ in 0..MAX_COMMIT_RETRIES {
            // Pin the epoch *before* loading the base word, so that the pages
            // reachable from its root cannot be reclaimed while we walk them.
            // Root and height come from that same word, so they always match
            // the CAS base. The guard is dropped before try_commit so that the
            // commit's epoch advance + reclamation pass is not blocked by our pin.
            let staged_update;
            let base_version;
            let mut deleted = 0;
            staged_nodes.clear();
            reclaimed_nodes_local.clear();

            {
                let _guard = tree.epoch_mgr().pin();
                let base_word = tree.base_word();
                let base = PackedMeta::from_raw(base_word);
                base_version = BaseVersion { base_word };
                let mut current_root = base.root_node_id();
                let mut staged: Option<StagedMetadata> = None;
                let mut tracker = TransactionTracker::new();

                for op in &self.changes {
                    match op {
                        WriteOp::Insert(k, v) => {
                            let wr = tree.put_with_root_tracked(
                                k.as_slice(),
                                v.as_slice(),
                                current_root,
                                &mut tracker,
                            )?;
                            reclaimed_nodes_local.extend(wr.reclaimed_nodes);
                            staged_nodes.extend(wr.staged_nodes);
                            current_root = wr.new_root_id;
                            staged = Some(StagedMetadata {
                                root_id: wr.new_root_id,
                                height: wr.new_height,
                            });
                        }
                        WriteOp::Delete(k) => {
                            let Some(wr) =
                                tree.delete_with_root_tracked(k, current_root, &mut tracker)?
                            else {
                                continue;
                            };
                            deleted += 1;
                            reclaimed_nodes_local.extend(wr.reclaimed_nodes);
                            staged_nodes.extend(wr.staged_nodes);
                            current_root = wr.new_root_id;
                            staged = Some(StagedMetadata {
                                root_id: wr.new_root_id,
                                height: wr.new_height,
                            });
                        }
                    }
                }

                // Nothing changed (no operations, or only deletes of absent
                // keys): there is nothing to publish or make durable. The
                // replay read one committed version under the pin, so the
                // result is that version's.
                let Some(staged) = staged else {
                    self.changes.clear();
                    return Ok(TxnStatus::Committed { deleted: 0 });
                };
                staged_update = staged;
            } // _guard dropped here — epoch unpinned before commit

            let res = tree.try_commit(&base_version, staged_update);
            match res {
                Ok(()) | Err(CommitError::RebaseRequired) => {}
                // A test failpoint before the CAS: nothing was published, so
                // the staged pages are discarded as after a lost race.
                Err(CommitError::Injected) => {
                    tree.epoch_mgr()
                        .add_reclaim_candidates(0, std::mem::take(&mut staged_nodes));
                    return Err(TreeError::Commit(CommitError::Injected));
                }
                // Not a lost race: the root may already be published (NotDurable),
                // so its staged pages are live and must not be freed, and nothing
                // may be retried on top of it.
                Err(e) => return Err(TreeError::Commit(e)),
            }
            if res.is_ok() {
                // The tree holds the replaced pages until neither metadata slot
                // can point at them, and hands back those (of this commit or
                // earlier ones) that no slot needs any more. Retire those at the
                // current epoch (try_commit advanced it after publishing), then
                // run the commit's one reclaim pass. It comes after the retire,
                // so they are freed now, not at the next commit, if no reader is
                // pinned.
                let txn_id = PackedMeta::from_raw(base_version.base_word).txn_id() + 1;
                let ready =
                    tree.hold_replaced_pages(txn_id, std::mem::take(&mut reclaimed_nodes_local));
                let epoch_mgr = tree.epoch_mgr();
                epoch_mgr.add_reclaim_candidates(epoch_mgr.current(), ready);
                tree.reclaim_deferred()?;
                self.changes.clear();
                return Ok(TxnStatus::Committed { deleted });
            }
            // CAS conflict: discard speculative nodes, then retry on the new base.
            // These pages were never published so no reader can reference them since global
            // epoch starts at 1;
            // epoch 0 ensures they are freed on the next reclamation pass.
            tree.epoch_mgr()
                .add_reclaim_candidates(0, std::mem::take(&mut staged_nodes));
        }
        Ok(TxnStatus::Aborted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bplustree::tree::CommitError;
    use crate::database::metadata::Metadata;
    use crate::tests::common::{test_storage::TestStorage, test_tree};

    #[test]
    fn cas_mismatch_returns_rebase_required_with_no_side_effects() {
        let storage = TestStorage::new();
        let h = test_tree::<TestStorage>(storage, 128);
        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };

        // Simulate another writer already published
        #[cfg(any(test, feature = "testing"))]
        h.tree.test_force_publish(&Metadata {
            id: 1,
            root_node_id: 99,
            height: 2,
            size: 5,
            txn_id: 1,
            order: 128,
            checksum: 0,
        });

        let err = h.tree.try_commit(
            &base,
            StagedMetadata {
                root_id: 100,
                height: 3,
            },
        );
        assert!(matches!(err, Err(CommitError::RebaseRequired)));

        assert_eq!(h.storage.flush_count(), 0);
        let m = h.tree.metadata();
        assert_eq!(m.root_node_id, 99);
        assert_eq!(m.txn_id, 1);
    }

    #[test]
    fn metadata_write_failure_after_publish_is_not_durable() {
        let storage = TestStorage::new();
        let h = test_tree::<TestStorage>(storage, 128);
        h.storage.inject_commit_failure(true);

        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };
        let err = h
            .tree
            .try_commit(
                &base,
                StagedMetadata {
                    root_id: 2,
                    height: 2,
                },
            )
            .unwrap_err();
        assert!(matches!(err, CommitError::NotDurable(_)), "{err}");

        // Not rolled back: a reader may already have seen the new root. The node
        // pages were flushed before the metadata write; the metadata was not.
        let m = h.tree.metadata();
        assert_eq!(m.root_node_id, 2);
        assert_eq!(h.storage.flush_count(), 1);
    }

    #[test]
    fn flush_failure_after_publish_is_not_durable() {
        let storage = TestStorage::new();
        let h = test_tree::<TestStorage>(storage, 128);
        h.storage.inject_flush_failure(true);

        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };
        let err = h
            .tree
            .try_commit(
                &base,
                StagedMetadata {
                    root_id: 7,
                    height: 4,
                },
            )
            .unwrap_err();
        assert!(matches!(err, CommitError::NotDurable(_)), "{err}");

        // Published, not rolled back
        let m = h.tree.metadata();
        assert_eq!(m.root_node_id, 7);
        assert_eq!(m.txn_id, 2);
    }

    /// `try_commit` advances the epoch but frees nothing: the caller retires
    /// the replaced pages and runs the one reclaim pass (`WriteTransaction`).
    #[test]
    fn try_commit_advances_and_leaves_reclaim_to_the_caller() {
        let storage = TestStorage::new();
        let h = test_tree::<TestStorage>(storage, 128);
        h.tree.get_epoch_mgr().set_reclaim_list(1, vec![10, 11, 12]);
        let before = h.tree.get_epoch_mgr().current();

        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };
        h.tree
            .try_commit(
                &base,
                StagedMetadata {
                    root_id: 555,
                    height: 3,
                },
            )
            .unwrap();

        assert!(
            h.storage.freed_pages().is_empty(),
            "try_commit frees nothing"
        );
        let epoch_mgr = h.tree.get_epoch_mgr();
        assert!(epoch_mgr.current() > before, "the epoch advanced");
        assert_eq!(
            epoch_mgr.reclaim(epoch_mgr.oldest_active()),
            vec![10, 11, 12],
            "the caller's pass can free them"
        );
    }

    #[test]
    fn published_metadata_is_visible_immediately() {
        let storage = TestStorage::new();
        let h = test_tree::<TestStorage>(storage, 128);
        let base = BaseVersion {
            base_word: h.tree.base_word(),
        };
        h.tree
            .try_commit(
                &base,
                StagedMetadata {
                    root_id: 777,
                    height: 9,
                },
            )
            .unwrap();

        let m = h.tree.metadata();
        assert_eq!(m.root_node_id, 777);
        assert_eq!(m.height, 9);
    }
}
