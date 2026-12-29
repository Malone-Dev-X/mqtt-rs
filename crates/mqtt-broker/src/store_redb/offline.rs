//! Incremental per-entry offline queues with lazy legacy single-blob migration.

mod format;
mod maintenance;
mod push;
mod queue;

#[cfg(test)]
pub(super) use format::encode as encode_legacy;
pub(in crate::store_redb) use maintenance::{promote, purge_expired};
pub(in crate::store_redb) use push::{apply_push, enqueue, plan_push};
pub(in crate::store_redb) use queue::{next, non_empty, remove_entries, remove_queue};
