//! JSON-file ACL policy with exact principal grants and filter coverage for subscriptions.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use mqtt_proto::topic::{TopicFilter, TopicName};
mod filters;
use filters::{filter_covers, overlaps};

use crate::auth::{Acl, AclDecision, Identity};
use crate::error::{BrokerError, BrokerProtocolError};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum AclMode {
    #[default]
    Allowlist,
    Denylist,
}

#[derive(Debug)]
pub(crate) struct FileAcl {
    mode: AclMode,
    principals: HashMap<String, PrincipalGrants>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PrincipalGrantsFile {
    principal: String,
    publish: Vec<String>,
    subscribe: Vec<String>,
    deny_publish: Vec<String>,
    deny_subscribe: Vec<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AclFile {
    #[serde(default)]
    mode: AclMode,
    principals: Vec<PrincipalGrantsFile>,
}

#[derive(Debug)]
struct PrincipalGrants {
    publish: Vec<TopicFilter>,
    subscribe: Vec<TopicFilter>,
    deny_publish: Vec<TopicFilter>,
    deny_subscribe: Vec<TopicFilter>,
}

impl Acl for FileAcl {
    fn allow_publish(&self, identity: &Identity, topic: &str) -> AclDecision {
        let Some(grants) = self.principals.get(&identity.principal) else {
            return AclDecision::Deny;
        };
        let Ok(topic) = TopicName::new(topic) else {
            return AclDecision::Deny;
        };
        if grants.deny_publish.iter().any(|rule| rule.matches(&topic)) {
            return AclDecision::Deny;
        }
        self.decide(grants.publish.iter().any(|rule| rule.matches(&topic)))
    }

    fn allow_subscribe(&self, identity: &Identity, filter: &str) -> AclDecision {
        let Some(grants) = self.principals.get(&identity.principal) else {
            return AclDecision::Deny;
        };
        let Some(requested) = effective_subscription_filter(filter) else {
            return AclDecision::Deny;
        };
        let denied = |rule: &TopicFilter| {
            if let Some(rest) = rule.as_str().strip_prefix("$share/") {
                let Some((group, _)) = rest.split_once('/') else {
                    return true;
                };
                return filter
                    .strip_prefix("$share/")
                    .and_then(|s| s.split_once('/'))
                    .is_some_and(|(g, _)| g == group)
                    && effective_subscription_filter(rule.as_str())
                        .is_none_or(|r| overlaps(&r, &requested));
            }
            overlaps(rule, &requested)
        };
        if grants.deny_subscribe.iter().any(denied) {
            return AclDecision::Deny;
        }
        self.decide(grants.subscribe.iter().any(|rule| match self.mode {
            AclMode::Allowlist => rule.as_str() == filter || filter_covers(rule, &requested),
            AclMode::Denylist => denied(rule),
        }))
    }
}

impl FileAcl {
    fn decide(&self, matched: bool) -> AclDecision {
        if matched == (self.mode == AclMode::Allowlist) {
            AclDecision::Allow
        } else {
            AclDecision::Deny
        }
    }
}

/// Validate the complete wire filter before stripping the group prefix.
fn effective_subscription_filter(raw: &str) -> Option<TopicFilter> {
    let parsed = TopicFilter::new(raw).ok()?;
    if let Some(rest) = raw.strip_prefix("$share/") {
        let (group, filter) = rest.split_once('/')?;
        if group.is_empty() || group.contains(['+', '#']) {
            return None;
        }
        return TopicFilter::new(filter).ok();
    }
    Some(parsed)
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
        if grants.principal.trim().is_empty() {
            return Err(BrokerError::Protocol(BrokerProtocolError::AclFileJson(
                serde::de::Error::custom("empty ACL principal"),
            )));
        }
        if !seen.insert(grants.principal.clone()) {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AclFileDuplicatePrincipal,
            ));
        }
        let publish = |rules: &[String]| {
            rules
                .iter()
                .map(|filter| {
                    TopicFilter::new(filter).map_err(|_| {
                        BrokerError::Protocol(BrokerProtocolError::AclFileInvalidPublishFilter)
                    })
                })
                .collect::<Result<_, _>>()
        };
        let subscribe = |rules: &[String]| {
            rules
                .iter()
                .map(|filter| {
                    effective_subscription_filter(filter)
                        .and_then(|_| TopicFilter::new(filter).ok())
                        .ok_or_else(|| {
                            BrokerError::Protocol(
                                BrokerProtocolError::AclFileInvalidSubscribeFilter,
                            )
                        })
                })
                .collect::<Result<_, _>>()
        };
        principals.insert(
            grants.principal,
            PrincipalGrants {
                publish: publish(&grants.publish)?,
                subscribe: subscribe(&grants.subscribe)?,
                deny_publish: publish(&grants.deny_publish)?,
                deny_subscribe: subscribe(&grants.deny_subscribe)?,
            },
        );
    }

    Ok(FileAcl {
        mode: file.mode,
        principals,
    })
}

#[cfg(test)]
mod tests;
