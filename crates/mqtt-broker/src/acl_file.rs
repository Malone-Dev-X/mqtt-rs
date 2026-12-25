//! JSON-file ACL policy with exact principal grants and filter coverage for subscriptions.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use mqtt_proto::topic::{TopicFilter, TopicLevel, TopicName};
use mqtt_proto::validate::MAX_TOPIC_LEVELS;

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
    subscribe: Vec<TopicFilter>,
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
        let Some(grants) = self.principals.get(&identity.principal) else {
            return AclDecision::Deny;
        };
        // Preserve legacy exact grants, including literal $share/... strings.
        if grants
            .subscribe
            .iter()
            .any(|grant| grant.as_str() == filter)
        {
            return AclDecision::Allow;
        }
        let Some(requested) = effective_subscription_filter(filter) else {
            return AclDecision::Deny;
        };
        if grants
            .subscribe
            .iter()
            .any(|grant| filter_covers(grant, &requested))
        {
            AclDecision::Allow
        } else {
            AclDecision::Deny
        }
    }
}

/// Strip a valid shared-subscription prefix; invalid shared syntax stays an ordinary filter.
fn effective_subscription_filter(raw: &str) -> Option<TopicFilter> {
    if let Some(rest) = raw.strip_prefix("$share/")
        && let Some((group, filter)) = rest.split_once('/')
        && !group.is_empty()
        && !group.contains('+')
        && !group.contains('#')
        && !filter.is_empty()
        && let Ok(parsed) = TopicFilter::new(filter)
    {
        return Some(parsed);
    }
    TopicFilter::new(raw).ok()
}

#[derive(Debug, Clone, Copy)]
enum Segment<'a> {
    Literal(&'a str),
    Single,
}

struct Pattern<'a> {
    prefix: Vec<Segment<'a>>,
    hash: bool,
}

fn parse_pattern(filter: &TopicFilter) -> Pattern<'_> {
    let mut prefix = Vec::new();
    let mut hash = false;
    for level in filter.segments() {
        match level {
            TopicLevel::Literal(text) => prefix.push(Segment::Literal(text)),
            TopicLevel::Single => prefix.push(Segment::Single),
            TopicLevel::Multi => hash = true,
        }
    }
    Pattern { prefix, hash }
}

#[derive(Debug, Clone, Copy)]
enum Domain<'a> {
    None,
    AllNonSystem,
    Exact(&'a str),
}

fn non_system_domain<'a>(prefix: &[Segment<'a>]) -> Domain<'a> {
    match prefix.first() {
        None | Some(Segment::Single) => Domain::AllNonSystem,
        Some(Segment::Literal(text)) if text.starts_with('$') => Domain::None,
        Some(Segment::Literal(text)) => Domain::Exact(text),
    }
}

fn domain_covers(request: &Domain<'_>, grant: &Domain<'_>) -> bool {
    match (request, grant) {
        (Domain::AllNonSystem, Domain::AllNonSystem) => true,
        (Domain::Exact(_), Domain::AllNonSystem) => true,
        (Domain::Exact(request), Domain::Exact(grant)) => request == grant,
        _ => false,
    }
}

#[derive(Clone, Copy)]
struct Tail<'a> {
    prefix: &'a [Segment<'a>],
    hash: bool,
}

/// Whether every topic matched by `request` is also matched by `grant`.
fn filter_covers(grant: &TopicFilter, request: &TopicFilter) -> bool {
    let request = parse_pattern(request);
    let grant = parse_pattern(grant);
    let max_suffix = MAX_TOPIC_LEVELS.saturating_sub(1);

    // System topics can only be matched by a first-level literal starting with `$`.
    if let Some(Segment::Literal(first)) = request.prefix.first().copied()
        && first.starts_with('$')
    {
        let grant_system = matches!(
            grant.prefix.first(),
            Some(Segment::Literal(text)) if *text == first
        );
        if !grant_system
            || !suffix_covers(
                Tail {
                    prefix: &request.prefix[1..],
                    hash: request.hash,
                },
                Tail {
                    prefix: grant.prefix.get(1..).unwrap_or_default(),
                    hash: grant.hash,
                },
                0,
                max_suffix,
            )
        {
            return false;
        }
    }

    let request_domain = non_system_domain(&request.prefix);
    if matches!(request_domain, Domain::None) {
        return true;
    }
    let grant_domain = non_system_domain(&grant.prefix);
    if !domain_covers(&request_domain, &grant_domain) {
        return false;
    }
    let min_suffix = usize::from(matches!(request_domain, Domain::Exact("")));
    let request_suffix = if request.prefix.is_empty() {
        &request.prefix[..]
    } else {
        &request.prefix[1..]
    };
    let grant_suffix = if grant.prefix.is_empty() {
        &grant.prefix[..]
    } else {
        &grant.prefix[1..]
    };
    suffix_covers(
        Tail {
            prefix: request_suffix,
            hash: request.hash,
        },
        Tail {
            prefix: grant_suffix,
            hash: grant.hash,
        },
        min_suffix,
        max_suffix,
    )
}

/// Check suffix inclusion after the first topic level has been handled.
fn suffix_covers(request: Tail<'_>, grant: Tail<'_>, min_suffix: usize, max_suffix: usize) -> bool {
    for length in min_suffix..=max_suffix {
        let request_accepts = if request.hash {
            length >= request.prefix.len()
        } else {
            length == request.prefix.len()
        };
        if !request_accepts {
            continue;
        }
        let grant_accepts = if grant.hash {
            length >= grant.prefix.len()
        } else {
            length == grant.prefix.len()
        };
        if !grant_accepts {
            return false;
        }
        for (index, segment) in grant.prefix.iter().enumerate() {
            let Segment::Literal(grant_literal) = segment else {
                continue;
            };
            let request_literal = match request.prefix.get(index) {
                Some(Segment::Single) | None => None,
                Some(Segment::Literal(text)) => Some(text),
            };
            let always_matches = matches!(request_literal, Some(text) if *text == *grant_literal);
            if !always_matches {
                return false;
            }
        }
    }
    true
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
        let subscribe = grants
            .subscribe
            .iter()
            .map(|filter| {
                TopicFilter::new(filter).map_err(|_| {
                    BrokerError::Protocol(BrokerProtocolError::AclFileInvalidSubscribeFilter)
                })
            })
            .collect::<Result<_, _>>()?;
        principals.insert(grants.principal, PrincipalGrants { publish, subscribe });
    }

    Ok(FileAcl { principals })
}

#[cfg(test)]
mod tests;
