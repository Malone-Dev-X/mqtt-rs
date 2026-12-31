//! JSON-file ACL policy with principal/group grants and filter coverage for subscriptions.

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
    principals: HashMap<String, RuleSet>,
    groups: HashMap<String, RuleSet>,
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

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct GroupGrantsFile {
    group: String,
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
    #[serde(default)]
    principals: Vec<PrincipalGrantsFile>,
    #[serde(default)]
    groups: Vec<GroupGrantsFile>,
}

#[derive(Debug)]
struct RuleSet {
    publish: Vec<TopicFilter>,
    subscribe: Vec<TopicFilter>,
    deny_publish: Vec<TopicFilter>,
    deny_subscribe: Vec<TopicFilter>,
}

impl Acl for FileAcl {
    fn allow_publish(&self, identity: &Identity, topic: &str) -> AclDecision {
        let Ok(topic) = TopicName::new(topic) else {
            return AclDecision::Deny;
        };
        self.allow_publish_topic(identity, &topic)
    }

    fn allow_publish_topic(&self, identity: &Identity, topic: &TopicName) -> AclDecision {
        if self.rules(identity).next().is_none() {
            return AclDecision::Deny;
        }
        if self
            .rules(identity)
            .any(|grants| grants.deny_publish.iter().any(|rule| rule.matches(topic)))
        {
            return AclDecision::Deny;
        }
        let matched = self
            .rules(identity)
            .any(|grants| grants.publish.iter().any(|rule| rule.matches(topic)));
        self.decide(matched)
    }

    fn allow_subscribe(&self, identity: &Identity, filter: &str) -> AclDecision {
        if self.rules(identity).next().is_none() {
            return AclDecision::Deny;
        }
        let Some(requested) = effective_subscription_filter(filter) else {
            return AclDecision::Deny;
        };
        if self.rules(identity).any(|grants| {
            grants
                .deny_subscribe
                .iter()
                .any(|rule| deny_matches(rule, filter, &requested))
        }) {
            return AclDecision::Deny;
        }
        let matched = self.rules(identity).any(|grants| {
            grants.subscribe.iter().any(|rule| match self.mode {
                AclMode::Allowlist => rule.as_str() == filter || filter_covers(rule, &requested),
                AclMode::Denylist => deny_matches(rule, filter, &requested),
            })
        });
        self.decide(matched)
    }
}

impl FileAcl {
    /// Iterate the principal rule and each matching group rule; duplicate group names are
    /// harmless because every caller combines results with boolean any/exists predicates.
    fn rules<'a>(&'a self, identity: &'a Identity) -> impl Iterator<Item = &'a RuleSet> + 'a {
        self.principals.get(&identity.principal).into_iter().chain(
            identity
                .groups
                .iter()
                .filter_map(|group| self.groups.get(group)),
        )
    }

    fn decide(&self, matched: bool) -> AclDecision {
        if matched == (self.mode == AclMode::Allowlist) {
            AclDecision::Allow
        } else {
            AclDecision::Deny
        }
    }
}

/// A denied filter must block even a partially overlapping subscription.
fn deny_matches(rule: &TopicFilter, filter: &str, requested: &TopicFilter) -> bool {
    if let Some(rest) = rule.as_str().strip_prefix("$share/") {
        let Some((group, _)) = rest.split_once('/') else {
            return true;
        };
        return filter
            .strip_prefix("$share/")
            .and_then(|s| s.split_once('/'))
            .is_some_and(|(g, _)| g == group)
            && effective_subscription_filter(rule.as_str())
                .is_none_or(|r| overlaps(&r, requested));
    }
    overlaps(rule, requested)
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

fn parse_rules(
    publish: &[String],
    subscribe: &[String],
    deny_publish: &[String],
    deny_subscribe: &[String],
) -> Result<RuleSet, BrokerError> {
    let parse_publish = |rules: &[String]| {
        rules
            .iter()
            .map(|filter| {
                TopicFilter::new(filter).map_err(|_| {
                    BrokerError::Protocol(BrokerProtocolError::AclFileInvalidPublishFilter)
                })
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let parse_subscribe = |rules: &[String]| {
        rules
            .iter()
            .map(|filter| {
                effective_subscription_filter(filter)
                    .and_then(|_| TopicFilter::new(filter).ok())
                    .ok_or(BrokerError::Protocol(
                        BrokerProtocolError::AclFileInvalidSubscribeFilter,
                    ))
            })
            .collect::<Result<Vec<_>, _>>()
    };
    Ok(RuleSet {
        publish: parse_publish(publish)?,
        subscribe: parse_subscribe(subscribe)?,
        deny_publish: parse_publish(deny_publish)?,
        deny_subscribe: parse_subscribe(deny_subscribe)?,
    })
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
        if grants.principal.is_empty() || grants.principal.trim() != grants.principal {
            return Err(BrokerError::Protocol(BrokerProtocolError::AclFileJson(
                serde::de::Error::custom(
                    "ACL principal must be non-empty without surrounding whitespace",
                ),
            )));
        }
        if !seen.insert(grants.principal.clone()) {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AclFileDuplicatePrincipal,
            ));
        }
        principals.insert(
            grants.principal,
            parse_rules(
                &grants.publish,
                &grants.subscribe,
                &grants.deny_publish,
                &grants.deny_subscribe,
            )?,
        );
    }

    let mut groups = HashMap::with_capacity(file.groups.len());
    let mut seen_groups = HashSet::with_capacity(file.groups.len());
    for grants in file.groups {
        if grants.group.is_empty() || grants.group.trim() != grants.group {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AclFileInvalidGroupName,
            ));
        }
        if !seen_groups.insert(grants.group.clone()) {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::AclFileDuplicateGroup,
            ));
        }
        groups.insert(
            grants.group,
            parse_rules(
                &grants.publish,
                &grants.subscribe,
                &grants.deny_publish,
                &grants.deny_subscribe,
            )?,
        );
    }

    Ok(FileAcl {
        mode: file.mode,
        principals,
        groups,
    })
}

#[cfg(test)]
mod tests;
