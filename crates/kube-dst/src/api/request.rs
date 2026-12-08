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

/// Splits a query string into its parameters; a repeated key keeps the last value.
pub(crate) fn parse_query(query: Option<&str>) -> BTreeMap<String, String> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (k.to_owned(), v.to_owned()),
            None => (pair.to_owned(), String::new()),
        })
        .collect()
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
    fn parses_query_parameters() {
        let q = parse_query(Some("watch=true&resourceVersion=12&&flag"));
        assert_eq!(q.get("watch").map(String::as_str), Some("true"));
        assert_eq!(q.get("resourceVersion").map(String::as_str), Some("12"));
        assert_eq!(q.get("flag").map(String::as_str), Some(""));
        assert!(parse_query(None).is_empty());
    }
}
