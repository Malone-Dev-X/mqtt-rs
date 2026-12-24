use alloc::string::String;
use alloc::vec::Vec;

use super::{Property, PropertyId, UserProperty};
use crate::error::ProtoError;

/// Property set. Always empty on v3 connections.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Properties {
    props: Vec<Property>,
}

impl Properties {
    /// Create an empty property set.
    pub fn new() -> Self {
        Self { props: Vec::new() }
    }

    /// Whether the set is empty (v3 semantics).
    pub fn is_empty(&self) -> bool {
        self.props.is_empty()
    }

    /// Insert a property; duplicates are protocol errors except for User Property / Subscription Identifier.
    pub fn insert(&mut self, p: Property) -> Result<(), ProtoError> {
        // A value that cannot be represented on the wire must not enter the set;
        // this keeps the property encoder infallible.
        crate::wire::property_value_len(&p)?;
        let id = p.id();
        if !id.allows_multiple() && self.props.iter().any(|q| q.id() == id) {
            return Err(ProtoError::DuplicateProperty(id));
        }
        self.props.push(p);
        Ok(())
    }

    /// Get the first matching property (use `all` for multiple Subscription Identifiers).
    pub fn get(&self, id: PropertyId) -> Option<&Property> {
        self.props.iter().find(|p| p.id() == id)
    }

    /// Get multiple values for a property (User Property / Subscription Identifier).
    pub fn all(&self, id: PropertyId) -> impl Iterator<Item = &Property> {
        self.props.iter().filter(move |p| p.id() == id)
    }

    /// Build User Properties from (key, value) pairs.
    /// Silently skip invalid UTF-8 keys/values (including U+0000).
    #[must_use]
    pub fn from_user_props(pairs: &[(String, String)]) -> Self {
        let mut p = Self::new();
        for (k, v) in pairs {
            if let Ok(up) = UserProperty::new(k.clone(), v.clone()) {
                let _ = p.insert(Property::UserProp(up));
            }
        }
        p
    }

    /// Iterate over stored properties in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = &Property> {
        self.props.iter()
    }
}

impl FromIterator<Property> for Properties {
    fn from_iter<I: IntoIterator<Item = Property>>(iter: I) -> Self {
        let mut s = Properties::new();
        for p in iter {
            // Callers ensure uniqueness; ignore duplicate errors to match the FromIterator signature.
            let _ = s.insert(p);
        }
        s
    }
}
