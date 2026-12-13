//! Which state a read is served from: the `resourceVersion` and
//! `resourceVersionMatch` rules of list and get, plus injected staleness.

use std::collections::BTreeMap;

use http::StatusCode;

use super::response::{self, ResponseBody};
use crate::faults::FaultLayer;

/// Attached to a response served from an older state, so the trace can say so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StaleRead(pub u64);

/// The state a read sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum View {
    /// The current state.
    Latest,
    /// The state right after this resourceVersion.
    At(u64),
}

/// Applies Kubernetes' read semantics:
///
/// - no `resourceVersion`: a consistent read of the latest state;
/// - `resourceVersion=0`: any state, possibly cached and stale;
/// - `resourceVersion=N` (or `resourceVersionMatch=NotOlderThan`): any state at
///   least as new as N;
/// - `resourceVersionMatch=Exact`: exactly the state at N.
///
/// A version newer than the store is a timeout, as on a real server whose cache
/// never catches up; one older than the compacted history is `410 Gone`.
pub(crate) fn choose(
    query: &BTreeMap<String, String>,
    current: u64,
    oldest: u64,
    faults: Option<&FaultLayer>,
    what: &str,
) -> Result<View, Box<http::Response<ResponseBody>>> {
    let requested = query.get("resourceVersion").map(String::as_str);
    let matching = query.get("resourceVersionMatch").map(String::as_str);
    let stale = |floor: u64| {
        faults
            .and_then(|f| f.stale_version(floor.max(oldest), current, what))
            .map_or(View::Latest, View::At)
    };
    let version = match requested {
        None | Some("") => return Ok(View::Latest),
        Some("0") if matching != Some("Exact") => return Ok(stale(0)),
        Some(text) => text.parse::<u64>().map_err(|_| {
            Box::new(response::bad_request(&format!(
                "invalid resourceVersion {text:?}"
            )))
        })?,
    };
    if version > current {
        return Err(Box::new(response::status(
            StatusCode::GATEWAY_TIMEOUT,
            "Timeout",
            &format!("Timeout: Too large resource version: {version}, current: {current}"),
            None,
        )));
    }
    match matching {
        Some("Exact") if version < oldest => Err(Box::new(response::status(
            StatusCode::GONE,
            "Expired",
            &format!("too old resource version: {version} ({oldest})"),
            None,
        ))),
        Some("Exact") => Ok(View::At(version)),
        None | Some("NotOlderThan") => Ok(stale(version)),
        Some(other) => Err(Box::new(response::bad_request(&format!(
            "unsupported resourceVersionMatch {other:?}"
        )))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{View, choose};
    use crate::faults::{FaultLayer, Faults};

    fn query(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn code(result: Result<View, Box<http::Response<super::ResponseBody>>>) -> u16 {
        match result {
            Ok(view) => panic!("expected an error, got {view:?}"),
            Err(reply) => reply.status().as_u16(),
        }
    }

    #[test]
    fn without_faults_every_read_is_fresh_or_exact() {
        let at = |pairs: &[(&str, &str)]| choose(&query(pairs), 10, 3, None, "r");
        assert_eq!(at(&[]).ok(), Some(View::Latest));
        assert_eq!(at(&[("resourceVersion", "0")]).ok(), Some(View::Latest));
        assert_eq!(at(&[("resourceVersion", "7")]).ok(), Some(View::Latest));
        let exact = [("resourceVersion", "7"), ("resourceVersionMatch", "Exact")];
        assert_eq!(at(&exact).ok(), Some(View::At(7)));
        let gone = [("resourceVersion", "2"), ("resourceVersionMatch", "Exact")];
        assert_eq!(code(at(&gone)), 410);
        assert_eq!(code(at(&[("resourceVersion", "11")])), 504);
        assert_eq!(code(at(&[("resourceVersion", "x")])), 400);
        let odd = [("resourceVersion", "7"), ("resourceVersionMatch", "Newest")];
        assert_eq!(code(at(&odd)), 400);
    }

    #[test]
    fn stale_reads_stay_within_what_the_request_allows() {
        let faults = FaultLayer::new(Faults::none().stale_reads(1.0).stale_window(100), 9);
        for _ in 0..200 {
            let any = choose(
                &query(&[("resourceVersion", "0")]),
                50,
                5,
                Some(&faults),
                "r",
            );
            if let Ok(View::At(v)) = any {
                assert!((5..50).contains(&v), "{v}");
            }
            let newer = choose(
                &query(&[("resourceVersion", "40")]),
                50,
                5,
                Some(&faults),
                "r",
            );
            if let Ok(View::At(v)) = newer {
                assert!((40..50).contains(&v), "{v}");
            }
            let fresh = choose(&query(&[]), 50, 5, Some(&faults), "r");
            assert_eq!(
                fresh.ok(),
                Some(View::Latest),
                "consistent reads are never stale"
            );
        }
    }
}
