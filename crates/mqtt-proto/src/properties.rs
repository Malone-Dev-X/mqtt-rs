//! MQTT 5.0 Properties: types, duplicate rules, and per-packet allowed sets.
//!
//! All v5 properties, including multiple User Property values. Duplicates are protocol errors (except User Property).
//! Property identifiers follow the OASIS MQTT 5.0 specification.

mod allowed;
mod collection;
mod id;
mod value;

pub use allowed::{validate_packet_properties, validate_property_values};
pub use collection::Properties;
pub use id::PropertyId;
pub use value::{Property, UserProperty};

#[cfg(test)]
mod tests;
