//! Topic names, subscription filters, and matching rules.
//!
//! `TopicName` forbids wildcards; `TopicFilter` supports `+`/`#` (`#` last or alone; `+` occupies a level).
//! Strict UTF-8 validation (no U+0000); configurable topic depth limit (default 64).

mod filter;
mod name;

pub use filter::{TopicFilter, TopicLevel};
pub use name::TopicName;

#[cfg(test)]
mod tests;
