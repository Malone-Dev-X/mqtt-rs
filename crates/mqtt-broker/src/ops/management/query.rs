//! Query-string parsing and validation for the management API.

use std::collections::HashSet;

use super::super::http::Response;
use super::bad_request;

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;

pub(super) fn parse_paging(query: Option<&str>) -> Result<(usize, usize), Response> {
    let mut limit = DEFAULT_LIMIT;
    let mut offset = 0usize;
    for (key, value) in parse_query(query)? {
        match key.as_str() {
            "limit" => {
                limit = value
                    .parse::<usize>()
                    .ok()
                    .filter(|value| (1..=MAX_LIMIT).contains(value))
                    .ok_or_else(|| bad_request("limit must be an integer in 1..=1000"))?;
            }
            "offset" => {
                offset = value
                    .parse::<usize>()
                    .ok()
                    .ok_or_else(|| bad_request("offset must be a non-negative integer"))?;
            }
            _ => return Err(bad_request("unknown query parameter")),
        }
    }
    Ok((limit, offset))
}

pub(super) fn parse_single_topic(query: Option<&str>) -> Result<String, Response> {
    let mut topic = None;
    for (key, value) in parse_query(query)? {
        if key != "topic" || topic.is_some() {
            return Err(bad_request(
                "DELETE /api/v1/retained requires exactly one topic parameter",
            ));
        }
        topic = Some(value);
    }
    let Some(topic) = topic else {
        return Err(bad_request("missing topic parameter"));
    };
    if mqtt_proto::TopicName::new(&topic).is_err() {
        return Err(bad_request("invalid topic name"));
    }
    Ok(topic)
}

fn parse_query(query: Option<&str>) -> Result<Vec<(String, String)>, Response> {
    let Some(query) = query else {
        return Ok(Vec::new());
    };
    if query.is_empty() {
        return Ok(Vec::new());
    }
    let mut pairs = Vec::new();
    let mut seen = HashSet::new();
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return Err(bad_request("query parameters must be key=value pairs"));
        };
        let key = percent_decode(key).map_err(|()| bad_request("invalid query encoding"))?;
        let value = percent_decode(value).map_err(|()| bad_request("invalid query encoding"))?;
        if key.is_empty() || !seen.insert(key.clone()) {
            return Err(bad_request("query parameters must be non-empty and unique"));
        }
        pairs.push((key, value));
    }
    Ok(pairs)
}

pub(super) fn percent_decode(input: &str) -> Result<String, ()> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let high = *bytes.get(index + 1).ok_or(())?;
                let low = *bytes.get(index + 2).ok_or(())?;
                let byte = (hex_value(high).ok_or(())? << 4) | hex_value(low).ok_or(())?;
                decoded.push(byte);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| ())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
