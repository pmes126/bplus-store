// Test fixtures cast small generated counts and indices between integer types.
#![allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]

#[cfg(test)]
pub mod api_db;
#[cfg(test)]
pub mod codec_tests;
pub mod common;
#[cfg(test)]
pub mod concurrent_stress;
#[cfg(test)]
pub mod epoch_tests;
#[cfg(test)]
pub mod format_golden;
#[cfg(test)]
pub mod range_iter;
#[cfg(test)]
pub mod tree_edge_cases;
#[cfg(test)]
pub mod tree_ops;
pub mod txn_commit;
#[cfg(test)]
pub mod txn_edge_cases;
