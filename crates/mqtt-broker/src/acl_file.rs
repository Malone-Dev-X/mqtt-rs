//! JSON-file ACL policy with exact principal grants.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use mqtt_proto::topic::{TopicFilter, TopicName};

use crate::auth::{Acl, AclDecision, Identity};
use crate::error::{BrokerError, BrokerProtocolError};

#[derive(Debug)]
pub(crate) struct FileAcl {
    principals: HashMap<String, PrincipalGrants>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
struct PrincipalGrantsFile {
    principal: String,
    publish: Vec<String>,
    subscribe: Vec<String>,
}

#[derive(Debug, serde::Deserialize)]
struct AclFile {
    principals: Vec<PrincipalGrantsFile>,
}

#[derive(Debug)]
struct PrincipalGrants {
    publish: Vec<TopicFilter>,
    subscribe: Vec<String>,
}

impl Acl for FileAcl {
    fn allow_publish(&self, identity: &Identity, topic: &str) -> AclDecision {
        let Some(grants) = self.principals.get(&identity.principal) else {
            return AclDecision::Deny;
        };
        let Ok(topic) = TopicName::new(topic) else {
            return AclDecision::Deny;
        };

        if grants.publish.iter().any(|filter| filter.matches(&topic)) {
            AclDecision::Allow
        } else {
            AclDecision::Deny
        }
    }

    fn allow_subscribe(&self, identity: &Identity, filter: &str) -> AclDecision {
        match self.principals.get(&identity.principal) {
            Some(grants) if grants.subscribe.iter().any(|grant| grant == filter) => {
                AclDecision::Allow
            }
            _ => AclDecision::Deny,
        }
    }
}

/// Load and validate a JSON ACL file.
///
/// # Errors
/// Returns a typed protocol error for unreadable, malformed, or invalid policy files.
pub(crate) fn load_acl_file(path: &Path) -> Result<FileAcl, BrokerError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| BrokerError::Protocol(BrokerProtocolError::AclFileRead(error)))?;
    let file: AclFile = serde_json::from_str(&text)
        .map_err(|error| BrokerError::Protocol(BrokerProtocolError::AclFileJson(error)))?;
    let mut principals = HashMap::with_capacity(file.principals.len());
    let mut seen = HashSet::with_capacity(file.principals.len());

    for grants in file.principals {
        if !seen.insert(grants.principal.clone()) {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AclFileDuplicatePrincipal,
            ));
        }
        let publish = grants
            .publish
            .iter()
            .map(|filter| {
                TopicFilter::new(filter).map_err(|_| {
                    BrokerError::Protocol(BrokerProtocolError::AclFileInvalidPublishFilter)
                })
            })
            .collect::<Result<_, _>>()?;
        for filter in &grants.subscribe {
            TopicFilter::new(filter).map_err(|_| {
                BrokerError::Protocol(BrokerProtocolError::AclFileInvalidSubscribeFilter)
            })?;
        }
        principals.insert(
            grants.principal,
            PrincipalGrants {
                publish,
                subscribe: grants.subscribe,
            },
        );
    }

    Ok(FileAcl { principals })
}

#[cfg(test)]
mod tests;
