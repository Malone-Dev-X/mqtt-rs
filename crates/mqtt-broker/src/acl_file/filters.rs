//! MQTT filter containment and intersection.
use mqtt_proto::topic::{TopicFilter, TopicLevel};
use mqtt_proto::validate::MAX_TOPIC_LEVELS;

#[derive(Debug, Clone, Copy)]
enum Segment<'a> {
    Literal(&'a str),
    Single,
}

struct Pattern<'a> {
    prefix: Vec<Segment<'a>>,
    hash: bool,
    unsupported: bool,
}

/// A denied filter must block even a partially overlapping subscription.
pub(super) fn overlaps(a: &TopicFilter, b: &TopicFilter) -> bool {
    if a.as_str().starts_with('$') != b.as_str().starts_with('$') {
        return false;
    }
    let (a, b) = (parse_pattern(a), parse_pattern(b));
    if a.unsupported || b.unsupported {
        return true;
    }
    if (!a.hash && a.prefix.len() < b.prefix.len()) || (!b.hash && b.prefix.len() < a.prefix.len())
    {
        return false;
    }
    // A single empty level is not a valid topic name.
    if ((!a.hash && a.prefix.len() == 1) || (!b.hash && b.prefix.len() == 1))
        && [a.prefix.first(), b.prefix.first()]
            .iter()
            .any(|s| matches!(s, Some(Segment::Literal(""))))
    {
        return false;
    }
    a.prefix
        .iter()
        .zip(&b.prefix)
        .all(|pair| !matches!(pair, (Segment::Literal(x), Segment::Literal(y)) if x != y))
}

fn parse_pattern(filter: &TopicFilter) -> Pattern<'_> {
    let mut prefix = Vec::new();
    let mut hash = false;
    let mut unsupported = false;
    for level in filter.segments() {
        match level {
            TopicLevel::Literal(text) => prefix.push(Segment::Literal(text)),
            TopicLevel::Single => prefix.push(Segment::Single),
            TopicLevel::Multi => hash = true,
            _ => unsupported = true,
        }
    }
    Pattern {
        prefix,
        hash,
        unsupported,
    }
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
pub(super) fn filter_covers(grant: &TopicFilter, request: &TopicFilter) -> bool {
    let request = parse_pattern(request);
    let grant = parse_pattern(grant);
    if request.unsupported || grant.unsupported {
        return false;
    }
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
