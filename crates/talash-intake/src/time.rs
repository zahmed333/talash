use talash_types::Micros;

fn digits(b: &[u8]) -> Option<u32> {
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(b.iter().fold(0u32, |a, d| a * 10 + (d - b'0') as u32))
}

fn is_leap(y: i64) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => 28 + is_leap(y) as u32,
    }
}

/// Days since 1970-01-01 (Hinnant's civil-from-days, inverted).
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m as i64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// RFC 3339 / ISO 8601 to microseconds since the epoch. The `T` may be a space
/// or `t`; the fraction is optional (digits past the sixth are truncated); the
/// offset is `Z`, `+hh:mm`, `+hhmm`, `+hh`, or absent (taken as UTC, which is
/// what the LangSmith SDK sends). Instants before 1970 are an error.
pub fn parse_rfc3339(s: &str) -> Result<Micros, String> {
    let bad = || format!("bad timestamp {:?}", s.chars().take(40).collect::<String>());
    let b = s.trim().as_bytes();
    if b.len() < 19 || !s.trim().is_ascii() {
        return Err(bad());
    }
    let sep_ok = matches!(b[10], b'T' | b't' | b' ') && b[4] == b'-' && b[7] == b'-' && b[13] == b':' && b[16] == b':';
    if !sep_ok {
        return Err(bad());
    }
    let y = digits(&b[0..4]).ok_or_else(bad)? as i64;
    let mo = digits(&b[5..7]).ok_or_else(bad)?;
    let d = digits(&b[8..10]).ok_or_else(bad)?;
    let h = digits(&b[11..13]).ok_or_else(bad)?;
    let mi = digits(&b[14..16]).ok_or_else(bad)?;
    let sec = digits(&b[17..19]).ok_or_else(bad)?;
    if !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || h > 23 || mi > 59 || sec > 60 {
        return Err(format!("timestamp out of range: {s:?}"));
    }
    let mut i = 19;
    let mut frac = 0u64;
    if i < b.len() && (b[i] == b'.' || b[i] == b',') {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return Err(bad());
        }
        let mut scale = 100_000u64;
        for &c in &b[start..i.min(start + 6)] {
            frac += (c - b'0') as u64 * scale;
            scale /= 10;
        }
    }
    let rest = &b[i..];
    let off_secs: i64 = match rest {
        [] | [b'Z'] | [b'z'] => 0,
        [sign @ (b'+' | b'-'), tz @ ..] => {
            let (oh, om) = match tz.len() {
                2 => (digits(tz), Some(0)),
                4 => (digits(&tz[..2]), digits(&tz[2..])),
                5 if tz[2] == b':' => (digits(&tz[..2]), digits(&tz[3..])),
                _ => (None, None),
            };
            let (oh, om) = (oh.ok_or_else(bad)?, om.ok_or_else(bad)?);
            if oh > 23 || om > 59 {
                return Err(bad());
            }
            let v = (oh * 3600 + om * 60) as i64;
            if *sign == b'-' {
                -v
            } else {
                v
            }
        }
        _ => return Err(bad()),
    };
    let days = days_from_civil(y, mo, d);
    let secs = days * 86_400 + (h * 3600 + mi * 60 + sec) as i64 - off_secs;
    if secs < 0 {
        return Err(format!("timestamp before 1970: {s:?}"));
    }
    Ok(secs as u64 * 1_000_000 + frac)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_zones() {
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00Z").unwrap(), 1_714_564_800_000_000);
        // naive means UTC
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00").unwrap(), 1_714_564_800_000_000);
        // 14:00 at +02:00 is 12:00Z
        assert_eq!(parse_rfc3339("2024-05-01T14:00:00+02:00").unwrap(), 1_714_564_800_000_000);
        assert_eq!(parse_rfc3339("2024-05-01T14:00:00+0200").unwrap(), 1_714_564_800_000_000);
        assert_eq!(parse_rfc3339("2024-05-01T07:30:00-04:30").unwrap(), 1_714_564_800_000_000);
        assert_eq!(parse_rfc3339("2024-05-01 12:00:00z").unwrap(), 1_714_564_800_000_000);
    }

    #[test]
    fn fractions() {
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00.5Z").unwrap(), 1_714_564_800_500_000);
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00.123456Z").unwrap(), 1_714_564_800_123_456);
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00.123456789Z").unwrap(), 1_714_564_800_123_456);
        assert_eq!(parse_rfc3339("2024-05-01T12:00:00.000001").unwrap(), 1_714_564_800_000_001);
    }

    #[test]
    fn leap_years() {
        // 2024 is a leap year, 2023 and 1900/2100 are not, 2000 is.
        assert_eq!(parse_rfc3339("2024-02-29T00:00:00Z").unwrap(), 1_709_164_800_000_000);
        assert_eq!(parse_rfc3339("2024-03-01T00:00:00Z").unwrap(), 1_709_251_200_000_000);
        assert!(parse_rfc3339("2023-02-29T00:00:00Z").is_err());
        assert!(parse_rfc3339("2100-02-29T00:00:00Z").is_err());
        assert_eq!(parse_rfc3339("2000-02-29T00:00:00Z").unwrap(), 951_782_400_000_000);
        assert_eq!(parse_rfc3339("2000-03-01T00:00:00Z").unwrap(), 951_868_800_000_000);
        assert_eq!(parse_rfc3339("2038-01-19T03:14:08Z").unwrap(), 2_147_483_648_000_000);
        assert_eq!(parse_rfc3339("2024-12-31T23:59:59Z").unwrap(), 1_735_689_599_000_000);
    }

    #[test]
    fn rejects_garbage() {
        for s in [
            "", "x", "2024-13-01T00:00:00Z", "2024-04-31T00:00:00Z", "2024-05-01T24:00:00Z", "2024-05-01T12:00:00+25:00",
            "2024-05-01T12:00:00.Z", "2024-05-01T12:00:00Zjunk", "1969-12-31T23:59:59Z", "2024-05-01T12:00:00+2", "２０２４-05-01T12:00:00Z",
            "2024-05-01T12:00:00+02:0",
        ] {
            assert!(parse_rfc3339(s).is_err(), "{s}");
        }
    }
}
