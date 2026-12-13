//! Timestamps for a simulated cluster: virtual seconds since a fixed epoch.

/// Every simulated cluster starts at this instant, 2026-01-01T00:00:00Z, so a
/// replay produces the same timestamps.
const EPOCH_DAYS_SINCE_1970: i64 = 20_454;

/// Formats `seconds` after the simulation epoch as RFC 3339, as Kubernetes
/// writes `creationTimestamp` and `deletionTimestamp`.
pub(crate) fn rfc3339(seconds: u64) -> String {
    let seconds = i64::try_from(seconds).unwrap_or(i64::MAX / 2);
    let days = EPOCH_DAYS_SINCE_1970 + seconds.div_euclid(86_400);
    let of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60
    )
}

/// Proleptic Gregorian date of a day count since 1970-01-01 (Howard Hinnant's
/// `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::rfc3339;

    #[test]
    fn formats_from_the_simulation_epoch() {
        assert_eq!(rfc3339(0), "2026-01-01T00:00:00Z");
        assert_eq!(rfc3339(3_723), "2026-01-01T01:02:03Z");
        assert_eq!(rfc3339(59 * 86_400), "2026-03-01T00:00:00Z");
        assert_eq!(rfc3339(365 * 86_400), "2027-01-01T00:00:00Z");
        assert_eq!(rfc3339(789 * 86_400 + 86_399), "2028-02-29T23:59:59Z");
    }
}
