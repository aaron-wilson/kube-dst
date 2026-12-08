//! Server-generated identifiers, drawn from the caller's seeded RNG.

use rand_core::RngCore;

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
