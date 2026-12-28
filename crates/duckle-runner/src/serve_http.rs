//! Pure HTTP parsing and host/origin helpers extracted from `serve.rs`.

use std::collections::HashMap;

/// Host part of an Origin/Host header value (drop scheme, port, path, ipv6 []).
pub(crate) fn header_host(s: &str) -> &str {
    let s = s.trim();
    let s = s
        .strip_prefix("http://")
        .or_else(|| s.strip_prefix("https://"))
        .unwrap_or(s);
    let s = s.split('/').next().unwrap_or(s);
    if let Some(rest) = s.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    s.rsplit_once(':').map(|(h, _)| h).unwrap_or(s)
}

pub(crate) fn header_authority(s: &str) -> &str {
    let no_scheme = s.split("://").nth(1).unwrap_or(s);
    no_scheme.split('/').next().unwrap_or(no_scheme)
}

/// Whether a host names this machine. `[::1]` is `::1` as a URL writes it,
/// and `--host [::1]` binds it. The console's mode and the rebinding guard
/// both ask here: when each kept a list, only one of them had `[::1]`.
pub(crate) fn is_loopback_host(h: &str) -> bool {
    matches!(h, "127.0.0.1" | "localhost" | "::1" | "[::1]")
}

pub(crate) fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

pub(crate) fn split_query(target: &str) -> (String, HashMap<String, String>) {
    let mut q = HashMap::new();
    let (path, qs) = match target.split_once('?') {
        Some((p, s)) => (p.to_string(), s),
        None => (target.to_string(), ""),
    };
    for pair in qs.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        q.insert(url_decode(k), url_decode(v));
    }
    (path, q)
}

pub(crate) fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let h = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]));
                if let (Some(a), Some(b)) = h {
                    out.push(a * 16 + b);
                    i += 3;
                    continue;
                }
                out.push(b'%');
                i += 1;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_and_authority_parsing() {
        assert_eq!(header_host("http://127.0.0.1:8080/api"), "127.0.0.1");
        assert_eq!(header_host("[::1]:8080"), "::1");
        assert_eq!(header_authority("https://127.0.0.1:8080/foo"), "127.0.0.1:8080");
        assert!(is_loopback_host("localhost"));
        assert!(!is_loopback_host("evil.example"));
    }

    #[test]
    fn query_and_url_decoding() {
        let (path, q) = split_query("/api/x?a=hello+world&b=%2Ftmp");
        assert_eq!(path, "/api/x");
        assert_eq!(q.get("a").map(String::as_str), Some("hello world"));
        assert_eq!(q.get("b").map(String::as_str), Some("/tmp"));
    }
}
