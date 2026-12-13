//! The only place kube-dst reads environment variables. Each is parsed and
//! validated here once, into an immutable `Config`.

use std::path::{Path, PathBuf};

/// Settings from the environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    /// `KUBE_DST_SEED`: run only this seed, to replay a failure.
    pub seed: Option<u64>,
    /// `KUBE_DST_TRACE_DIR`: where failing traces are written. Defaults to
    /// `target/kube-dst` in the workspace (the directory holding `Cargo.lock`).
    pub trace_dir: PathBuf,
    /// `KUBE_DST_CONFORMANCE`: the plain-HTTP URL of a real API server to run
    /// the conformance spec against, such as one `kubectl proxy` serves; `1`
    /// means `kubectl proxy`'s default address. Unset, empty or `0`: none.
    pub conformance: Option<String>,
}

/// Where `kubectl proxy` listens by default.
const KUBECTL_PROXY: &str = "http://127.0.0.1:8001";

impl Config {
    pub(crate) fn load() -> Result<Self, String> {
        Self::from(|name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid UTF-8")),
        })
    }

    fn from(env: impl Fn(&str) -> Result<Option<String>, String>) -> Result<Self, String> {
        let seed = env("KUBE_DST_SEED")?
            .map(|text| parse_seed(&text))
            .transpose()?;
        let trace_dir = match env("KUBE_DST_TRACE_DIR")? {
            Some(dir) if dir.trim().is_empty() => {
                return Err("KUBE_DST_TRACE_DIR must not be empty".to_owned());
            }
            Some(dir) => PathBuf::from(dir),
            None => default_trace_dir(),
        };
        let conformance = match env("KUBE_DST_CONFORMANCE")?.as_deref().map(str::trim) {
            None | Some("" | "0") => None,
            Some("1") => Some(KUBECTL_PROXY.to_owned()),
            Some(url) if url.starts_with("http://") => Some(url.to_owned()),
            Some(other) => {
                return Err(format!(
                    "KUBE_DST_CONFORMANCE must be 1 or an http:// URL (for example from kubectl proxy), got {other:?}"
                ));
            }
        };
        Ok(Self {
            seed,
            trace_dir,
            conformance,
        })
    }
}

/// A seed in decimal or as `0x`-prefixed hex, the form failure reports print.
pub(crate) fn parse_seed(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let parsed = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    };
    parsed.map_err(|_| format!("KUBE_DST_SEED must be a decimal or 0x-hex u64, got {text:?}"))
}

/// `target/kube-dst` next to the nearest `Cargo.lock` above the working
/// directory, which is where cargo puts `target` by default; the working
/// directory's own `target` if there is none.
fn default_trace_dir() -> PathBuf {
    let here = std::env::current_dir().unwrap_or_default();
    let root = here
        .ancestors()
        .find(|dir| dir.join("Cargo.lock").is_file())
        .map_or_else(|| here.clone(), Path::to_path_buf);
    root.join("target").join("kube-dst")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::{Config, parse_seed};

    fn with(vars: &[(&str, &str)]) -> Result<Config, String> {
        let vars: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Config::from(|name| Ok(vars.get(name).cloned()))
    }

    #[test]
    fn seeds_are_decimal_or_hex() {
        assert_eq!(parse_seed("10815"), Ok(10815));
        assert_eq!(parse_seed("0x2a7f"), Ok(0x2a7f));
        for bad in ["", "0x", "2a7f", "-1"] {
            assert!(parse_seed(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn reads_and_validates_the_environment() {
        let config = with(&[("KUBE_DST_SEED", "0x2"), ("KUBE_DST_TRACE_DIR", "/tmp/t")]).unwrap();
        assert_eq!(config.seed, Some(2));
        assert_eq!(config.trace_dir, PathBuf::from("/tmp/t"));
        assert_eq!(with(&[]).unwrap().seed, None);
        assert!(with(&[]).unwrap().trace_dir.ends_with("target/kube-dst"));
        assert!(with(&[("KUBE_DST_SEED", "nope")]).is_err());
        assert!(with(&[("KUBE_DST_TRACE_DIR", " ")]).is_err());
        let proxy = |value| with(&[("KUBE_DST_CONFORMANCE", value)]).map(|c| c.conformance);
        assert_eq!(proxy("1"), Ok(Some("http://127.0.0.1:8001".to_owned())));
        assert_eq!(proxy("0"), Ok(None));
        assert_eq!(
            proxy("http://localhost:9000"),
            Ok(Some("http://localhost:9000".to_owned()))
        );
        assert!(proxy("https://cluster.example").is_err());
    }
}
