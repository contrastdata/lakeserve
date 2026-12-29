//! Splits a URL as `java.net.URI` does, which is how Spark reads one. Each part is a slice of the
//! text as it was written: no letter changes case, no escape is decoded and no path is resolved.

use std::net::Ipv6Addr;

const ALPHA: u16 = 1;
const DIGIT: u16 = 1 << 1;
const SCHEME: u16 = 1 << 2;
/// The characters of a query, a fragment and an opaque part.
const URIC: u16 = 1 << 3;
const PATH: u16 = 1 << 4;
const USER_INFO: u16 = 1 << 5;
/// The characters of an authority that is not a server.
const REGISTRY: u16 = 1 << 6;
const SERVER: u16 = 1 << 7;
const SCOPE: u16 = 1 << 8;
/// A `%` before two hex digits, and any character above ASCII but spaces and control characters.
const ESCAPED: u16 = 1 << 15;

const CLASSES: [u16; 128] = {
    let mut classes = [0; 128];
    let mut at = 0;
    while at < 128 {
        let byte = at as u8;
        let mut class = 0;
        if byte.is_ascii_alphabetic() {
            class |= ALPHA;
        }
        if byte.is_ascii_digit() {
            class |= DIGIT;
        }
        if byte.is_ascii_alphanumeric() {
            class |= SCHEME | URIC | PATH | USER_INFO | REGISTRY | SERVER | SCOPE;
        }
        class |= match byte {
            b'-' | b'.' => SCHEME | URIC | PATH | USER_INFO | REGISTRY | SERVER,
            b'+' => SCHEME | URIC | PATH | USER_INFO | REGISTRY | SERVER,
            b'_' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')' | b':' | b'&' | b'=' | b'$' | b',' => {
                URIC | PATH | USER_INFO | REGISTRY | SERVER
            }
            b';' => URIC | PATH | USER_INFO | REGISTRY | SERVER,
            b'@' => URIC | PATH | REGISTRY | SERVER,
            b'/' => URIC | PATH,
            b'?' => URIC,
            b'[' | b']' => URIC | SERVER,
            _ => 0,
        };
        if matches!(byte, b'_' | b'.') {
            class |= SCOPE;
        }
        classes[at] = class;
        at += 1;
    }
    classes
};

/// Whether every character of `text` is of one of `classes`.
fn all_of(text: &str, classes: u16) -> bool {
    let bytes = text.as_bytes();
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        at += 1;
        if byte.is_ascii() {
            if CLASSES[usize::from(byte)] & classes != 0 {
                continue;
            }
            let hex = bytes.get(at..at + 2).unwrap_or_default();
            if byte != b'%'
                || classes & ESCAPED == 0
                || hex.len() < 2
                || !hex.iter().all(u8::is_ascii_hexdigit)
            {
                return false;
            }
            at += 2;
        } else {
            let start = at - 1;
            let Some(c) = text.get(start..).and_then(|rest| rest.chars().next()) else {
                return false;
            };
            if classes & ESCAPED == 0 || c.is_whitespace() || c.is_control() {
                return false;
            }
            at = start + c.len_utf8();
        }
    }
    true
}

/// `text` up to the first of `ends`, and the rest from there.
fn split_before<'a>(text: &'a str, ends: &[u8]) -> (&'a str, &'a str) {
    let end = text.bytes().position(|byte| ends.contains(&byte));
    text.split_at(end.unwrap_or(text.len()))
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct JavaUri<'a> {
    pub scheme: Option<&'a str>,
    pub authority: Option<&'a str>,
    pub user_info: Option<&'a str>,
    pub host: Option<&'a str>,
    pub path: Option<&'a str>,
    pub query: Option<&'a str>,
    /// The path with the query.
    pub file: Option<&'a str>,
    pub fragment: Option<&'a str>,
}

impl<'a> JavaUri<'a> {
    /// The parts of `value`, or `None` if it is not a URI.
    pub fn parse(value: &'a str) -> Option<Self> {
        let mut uri = Self::default();
        let (value, fragment) = match value.split_once('#') {
            Some((value, fragment)) => (value, Some(fragment)),
            None => (value, None),
        };
        if !all_of(fragment.unwrap_or_default(), URIC | ESCAPED) {
            return None;
        }
        uri.fragment = fragment;

        let mut rest = value;
        let (scheme, after) = split_before(value, b":/?");
        if let Some(after) = after.strip_prefix(':') {
            if !scheme.starts_with(|c: char| c.is_ascii_alphabetic()) || !all_of(scheme, SCHEME) {
                return None;
            }
            uri.scheme = Some(scheme);
            if !after.starts_with('/') {
                // An opaque URI, such as `mailto:a@b.com`, has no parts but its scheme.
                return (!after.is_empty() && all_of(after, URIC | ESCAPED)).then_some(uri);
            }
            rest = after;
        }
        if let Some(after) = rest.strip_prefix("//") {
            let (authority, after) = split_before(after, b"/?");
            if !authority.is_empty() {
                uri.set_authority(authority)?;
            } else if after.is_empty() && fragment.is_none() {
                return None;
            }
            rest = after;
        }
        let (path, query) = split_before(rest, b"?");
        if !all_of(path, PATH | ESCAPED) || !all_of(query, URIC | ESCAPED) {
            return None;
        }
        uri.path = Some(path);
        uri.query = query.strip_prefix('?');
        uri.file = Some(rest);
        Some(uri)
    }

    /// Reads `[user@]host[:port]`, or any name of a registry, which has no parts.
    fn set_authority(&mut self, authority: &'a str) -> Option<()> {
        let is_address = authority.contains(']');
        // The scope of an address is after a `%` that does not have to be an escape.
        let is_server = match is_address {
            true => authority
                .split('%')
                .all(|part| all_of(part, SERVER | ESCAPED)),
            false => all_of(authority, SERVER | ESCAPED),
        };
        if is_server && let Some((user_info, host)) = server(authority) {
            (self.user_info, self.host) = (user_info, Some(host));
        } else if !all_of(authority, REGISTRY | ESCAPED) {
            return None;
        }
        self.authority = Some(authority);
        Some(())
    }
}

/// The user and the host of an authority that names a server.
fn server(authority: &str) -> Option<(Option<&str>, &str)> {
    let (user_info, rest) = match authority.split_once('@') {
        Some((user_info, rest)) => (Some(user_info), rest),
        None => (None, authority),
    };
    if !all_of(user_info.unwrap_or_default(), USER_INFO | ESCAPED) {
        return None;
    }
    let (host, port) = if rest.starts_with('[') {
        let (host, port) = rest.split_at(rest.find(']')? + 1);
        let address = &host[1..host.len() - 1];
        let (address, scope) = match address.split_once('%') {
            Some((address, scope)) => (address, Some(scope)),
            None => (address, None),
        };
        let is_scope = |scope: &str| !scope.is_empty() && all_of(scope, SCOPE);
        if address.parse::<Ipv6Addr>().is_err() || !scope.is_none_or(is_scope) {
            return None;
        }
        (host, port)
    } else {
        let (host, port) = split_before(rest, b":");
        if !is_ipv4(host) && !is_host_name(host) {
            return None;
        }
        (host, port)
    };
    let is_port = match port.strip_prefix(':') {
        Some(port) => port.is_empty() || all_of(port, DIGIT) && port.parse::<i32>().is_ok(),
        None => port.is_empty(),
    };
    is_port.then_some((user_info, host))
}

/// Four numbers up to 255, which can have leading zeros.
fn is_ipv4(host: &str) -> bool {
    host.starts_with(|c: char| c.is_ascii_digit())
        && host.split('.').count() == 4
        && host.split('.').all(|part| {
            all_of(part, DIGIT) && part.parse::<i32>().is_ok_and(|number| number <= 255)
        })
}

/// Labels of letters, digits and inner dashes. The last of several starts with a letter.
fn is_host_name(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    let is_label = |label: &str| {
        let bytes = label.as_bytes();
        (bytes.iter()).all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
            && ![None, Some(&b'-')].contains(&bytes.first())
            && bytes.last() != Some(&b'-')
    };
    host.split('.').all(is_label)
        && (host.rsplit_once('.'))
            .is_none_or(|(_, last)| last.starts_with(|c: char| c.is_ascii_alphabetic()))
}
