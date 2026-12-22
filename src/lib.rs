//! B+ Tree library crate
#![allow(elided_lifetimes_in_paths)]

pub mod api;

pub(crate) mod codec;
pub(crate) mod tree_spec;

pub(crate) mod bplustree;

pub(crate) mod database;

pub(crate) mod keyfmt;

pub(crate) mod layout;

pub(crate) mod page;

pub(crate) mod storage;
#[cfg(test)]
pub(crate) mod tests;
