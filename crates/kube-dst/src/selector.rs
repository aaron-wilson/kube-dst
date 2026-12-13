//! Label and field selectors, as list and watch requests carry them.

use std::collections::BTreeSet;

use serde_json::Value;

/// A parsed `labelSelector` plus `fieldSelector`; an object is selected when
/// it satisfies every requirement of both.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Selection {
    labels: Vec<Requirement>,
    fields: Vec<(Field, bool, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Requirement {
    Equals(String, String),
    NotEquals(String, String),
    In(String, BTreeSet<String>),
    NotIn(String, BTreeSet<String>),
    Exists(String),
    DoesNotExist(String),
}

/// The only fields every kind can be selected on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    Name,
    Namespace,
}

impl Selection {
    /// Parses the two query values; either may be absent or empty.
    pub fn parse(labels: Option<&str>, fields: Option<&str>) -> Result<Self, String> {
        let labels = match labels.filter(|s| !s.trim().is_empty()) {
            Some(text) => split_terms(text)?
                .iter()
                .map(|term| parse_label(term))
                .collect::<Result<_, _>>()?,
            None => Vec::new(),
        };
        let fields = match fields.filter(|s| !s.trim().is_empty()) {
            Some(text) => text.split(',').map(parse_field).collect::<Result<_, _>>()?,
            None => Vec::new(),
        };
        Ok(Self { labels, fields })
    }

    /// Whether `obj` is selected. Everything is selected by an empty selection.
    pub fn matches(&self, obj: &Value) -> bool {
        let meta = &obj["metadata"];
        let label = |key: &str| meta["labels"][key].as_str();
        let labels_ok = self.labels.iter().all(|req| match req {
            Requirement::Equals(k, v) => label(k) == Some(v),
            Requirement::NotEquals(k, v) => label(k) != Some(v),
            Requirement::In(k, vs) => label(k).is_some_and(|l| vs.contains(l)),
            Requirement::NotIn(k, vs) => label(k).is_none_or(|l| !vs.contains(l)),
            Requirement::Exists(k) => label(k).is_some(),
            Requirement::DoesNotExist(k) => label(k).is_none(),
        });
        labels_ok
            && self.fields.iter().all(|(field, equal, value)| {
                let actual = match field {
                    Field::Name => meta["name"].as_str(),
                    Field::Namespace => meta["namespace"].as_str(),
                };
                (actual.unwrap_or("") == value) == *equal
            })
    }
}

/// Splits on commas that are not inside a parenthesized value set.
fn split_terms(text: &str) -> Result<Vec<String>, String> {
    let (mut terms, mut current, mut depth) = (Vec::new(), String::new(), 0u32);
    for c in text.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.checked_sub(1).ok_or("unbalanced ')' in selector")?,
            ',' if depth == 0 => {
                terms.push(std::mem::take(&mut current));
                continue;
            }
            _ => {}
        }
        current.push(c);
    }
    if depth != 0 {
        return Err("unbalanced '(' in selector".to_owned());
    }
    terms.push(current);
    Ok(terms.into_iter().map(|t| t.trim().to_owned()).collect())
}

/// Builds a requirement from a key and a value.
type Build = fn(String, String) -> Requirement;

fn parse_label(term: &str) -> Result<Requirement, String> {
    let bad = || format!("unable to parse requirement: {term:?}");
    if term.is_empty() {
        return Err(bad());
    }
    if let Some(key) = term.strip_prefix('!') {
        return Ok(Requirement::DoesNotExist(key.trim().to_owned()));
    }
    let ops: [(&str, Build); 3] = [
        ("!=", Requirement::NotEquals),
        ("==", Requirement::Equals),
        ("=", Requirement::Equals),
    ];
    for (op, build) in ops {
        if let Some((key, value)) = term.split_once(op) {
            return Ok(build(key.trim().to_owned(), value.trim().to_owned()));
        }
    }
    let words: Vec<&str> = term.splitn(2, char::is_whitespace).collect();
    match words.as_slice() {
        [key] if !key.contains(['<', '>', '(', ')']) => Ok(Requirement::Exists((*key).to_owned())),
        [key, rest] => {
            let rest = rest.trim();
            let (negated, set) = if let Some(set) = rest.strip_prefix("notin") {
                (true, set)
            } else if let Some(set) = rest.strip_prefix("in") {
                (false, set)
            } else {
                return Err(bad());
            };
            let inner = set
                .trim()
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .ok_or_else(bad)?;
            let values = inner.split(',').map(|v| v.trim().to_owned()).collect();
            let key = (*key).to_owned();
            Ok(if negated {
                Requirement::NotIn(key, values)
            } else {
                Requirement::In(key, values)
            })
        }
        _ => Err(bad()),
    }
}

fn parse_field(term: &str) -> Result<(Field, bool, String), String> {
    let term = term.trim();
    let (path, equal, value) = if let Some((p, v)) = term.split_once("!=") {
        (p, false, v)
    } else if let Some((p, v)) = term.split_once("==") {
        (p, true, v)
    } else if let Some((p, v)) = term.split_once('=') {
        (p, true, v)
    } else {
        return Err(format!("invalid field selector: {term:?}"));
    };
    let field = match path.trim() {
        "metadata.name" => Field::Name,
        "metadata.namespace" => Field::Namespace,
        other => return Err(format!("field label not supported: {other}")),
    };
    Ok((field, equal, value.trim().to_owned()))
}

#[cfg(test)]
mod tests;
