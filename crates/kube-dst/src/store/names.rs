//! Server-generated identifiers, drawn from the caller's seeded RNG.

use std::collections::BTreeMap;

use rand_core::RngCore;
use serde_json::Value;

use super::{Gvk, ObjectKey, StoreError, meta};

/// Retries for a unique `generateName` before reporting `AlreadyExists`; recent
/// API servers also retry collisions rather than failing on the first one.
const GENERATE_NAME_ATTEMPTS: usize = 8;

/// The key a new object will be stored under: its `name` if free, otherwise a
/// free name built from `generateName`.
pub(crate) fn choose_key(
    taken: &BTreeMap<ObjectKey, Value>,
    gvk: &Gvk,
    namespace: Option<&str>,
    obj: &Value,
    rng: &mut impl RngCore,
) -> Result<ObjectKey, StoreError> {
    if let Some(name) = meta::get(obj, "name") {
        let key = ObjectKey::new(gvk, namespace, name);
        if taken.contains_key(&key) {
            return Err(StoreError::AlreadyExists(Box::new(key)));
        }
        return Ok(key);
    }
    let prefix = meta::get(obj, "generateName")
        .ok_or_else(|| StoreError::Invalid("name or generateName is required".into()))?;
    let mut last = None;
    for _ in 0..GENERATE_NAME_ATTEMPTS {
        let name = format!("{prefix}{}", generate_suffix(rng));
        let key = ObjectKey::new(gvk, namespace, &name);
        if !taken.contains_key(&key) {
            return Ok(key);
        }
        last = Some(key);
    }
    Err(StoreError::AlreadyExists(Box::new(
        last.unwrap_or_else(|| ObjectKey::new(gvk, namespace, prefix)),
    )))
}

/// Characters the API server uses for `generateName` suffixes: no vowels, so
/// generated names never spell words, and no easily confused digits.
pub(crate) const SUFFIX_ALPHABET: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";
const SUFFIX_LEN: usize = 5;

/// A random 5-character suffix appended to `metadata.generateName`.
pub(crate) fn generate_suffix(rng: &mut impl RngCore) -> String {
    (0..SUFFIX_LEN)
        .map(|_| {
            let index = usize::try_from(rng.next_u32()).unwrap_or(0) % SUFFIX_ALPHABET.len();
            char::from(SUFFIX_ALPHABET[index])
        })
        .collect()
}

/// A random UUID in version-4 layout for `metadata.uid`.
pub(crate) fn uid(rng: &mut impl RngCore) -> String {
    let mut bytes = [0u8; 16];
    rng.fill_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}
