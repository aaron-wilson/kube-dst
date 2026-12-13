//! Parsing of Kubernetes REST paths and query strings.

use std::collections::BTreeMap;

/// What a request path addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub group: String,
    pub version: String,
    pub namespace: Option<String>,
    pub plural: String,
    pub name: Option<String>,
    pub subresource: Option<String>,
}

/// Parses `/api/{v}/...` and `/apis/{group}/{v}/...` paths. Returns `None` for
/// anything that is not a resource path.
pub(crate) fn parse_path(path: &str) -> Option<Target> {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let (group, version, rest) = match segments.as_slice() {
        ["api", version, rest @ ..] => ("", *version, rest),
        ["apis", group, version, rest @ ..] => (*group, *version, rest),
        _ => return None,
    };
    // `/namespaces/{ns}` alone addresses a Namespace object and `status` or
    // `finalize` after it is that object's subresource; any other third segment
    // turns it into a namespace-scoped collection.
    let (namespace, plural, tail) = match rest {
        ["namespaces", _, "status" | "finalize"] => (None, "namespaces", &rest[1..]),
        ["namespaces", ns, plural, tail @ ..] => (Some(*ns), *plural, tail),
        [plural, tail @ ..] => (None, *plural, tail),
        [] => return None,
    };
    let (name, subresource) = match tail {
        [] => (None, None),
        [name] => (Some(*name), None),
        [name, sub] => (Some(*name), Some(*sub)),
        _ => return None,
    };
    Some(Target {
        group: group.to_owned(),
        version: version.to_owned(),
        namespace: namespace.map(str::to_owned),
        plural: plural.to_owned(),
        name: name.map(str::to_owned),
        subresource: subresource.map(str::to_owned),
    })
}

/// Splits a query string into its decoded parameters; a repeated key keeps the
/// last value. Undecodable values are passed through as written.
pub(crate) fn parse_query(query: Option<&str>) -> BTreeMap<String, String> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (decode(k), decode(v)),
            None => (decode(pair), String::new()),
        })
        .collect()
}

/// Decodes `application/x-www-form-urlencoded` text: `%XX` escapes and `+` for
/// a space, which is how kube-client encodes selector values such as `app=x`.
fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        let escaped = (byte == b'%')
            .then(|| bytes.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match (byte, escaped) {
            (_, Some(decoded)) => {
                out.push(decoded);
                i += 3;
            }
            (b'+', None) => {
                out.push(b' ');
                i += 1;
            }
            (other, None) => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(
        path: &str,
    ) -> (
        String,
        Option<String>,
        String,
        Option<String>,
        Option<String>,
    ) {
        let t = parse_path(path).unwrap();
        (t.group, t.namespace, t.plural, t.name, t.subresource)
    }

    #[test]
    fn parses_core_and_group_paths() {
        let s = |v: &str| v.to_owned();
        let cases = [
            (
                "/api/v1/namespaces/ns/configmaps",
                (s(""), Some(s("ns")), s("configmaps"), None, None),
            ),
            (
                "/api/v1/namespaces/ns/configmaps/a",
                (s(""), Some(s("ns")), s("configmaps"), Some(s("a")), None),
            ),
            (
                "/api/v1/configmaps",
                (s(""), None, s("configmaps"), None, None),
            ),
            (
                "/api/v1/namespaces",
                (s(""), None, s("namespaces"), None, None),
            ),
            (
                "/api/v1/namespaces/ns",
                (s(""), None, s("namespaces"), Some(s("ns")), None),
            ),
            (
                "/api/v1/namespaces/ns/status",
                (
                    s(""),
                    None,
                    s("namespaces"),
                    Some(s("ns")),
                    Some(s("status")),
                ),
            ),
            (
                "/apis/x.io/v1/namespaces/ns/widgets/w/status",
                (
                    s("x.io"),
                    Some(s("ns")),
                    s("widgets"),
                    Some(s("w")),
                    Some(s("status")),
                ),
            ),
            (
                "/apis/x.io/v1/nodes/n1",
                (s("x.io"), None, s("nodes"), Some(s("n1")), None),
            ),
        ];
        for (path, expected) in cases {
            assert_eq!(target(path), expected, "{path}");
        }
    }

    #[test]
    fn rejects_non_resource_paths() {
        for path in ["/", "/healthz", "/api", "/api/v1", "/apis/x.io/v1/a/b/c/d"] {
            assert!(parse_path(path).is_none(), "{path}");
        }
    }

    #[test]
    fn decodes_escapes_and_plus() {
        let q = parse_query(Some(
            "labelSelector=app%3Dx%2Ctier+in+%28a%29&resourceVersion=%31%32",
        ));
        assert_eq!(
            q.get("labelSelector").map(String::as_str),
            Some("app=x,tier in (a)")
        );
        assert_eq!(q.get("resourceVersion").map(String::as_str), Some("12"));
        // Broken escapes stay as written rather than being guessed at.
        let odd = parse_query(Some("a=%zz&b=%4&c=%E2%28"));
        assert_eq!(odd.get("a").map(String::as_str), Some("%zz"));
        assert_eq!(odd.get("b").map(String::as_str), Some("%4"));
        assert_eq!(odd.get("c").map(String::as_str), Some("%E2%28"));
    }

    #[test]
    fn parses_query_parameters() {
        let q = parse_query(Some("watch=true&resourceVersion=12&&flag"));
        assert_eq!(q.get("watch").map(String::as_str), Some("true"));
        assert_eq!(q.get("resourceVersion").map(String::as_str), Some("12"));
        assert_eq!(q.get("flag").map(String::as_str), Some(""));
        assert!(parse_query(None).is_empty());
    }
}
