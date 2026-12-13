//! Python-compatible date/time/timedelta parsing and formatting.
//!
//! Django's SQLite UDFs are Python functions whose return values SQLite stores verbatim, and
//! Django's ORM then reads those values back and parses them. So the contract this extension has
//! to meet is not "a correct date string" — it is **byte-identical to what CPython's `str()`
//! would have produced**, because the converters on the way back (`django.db.backends.sqlite3
//! .operations.convert_datetimefield_value` and friends) parse exactly that shape.
//!
//! Three places where the obvious Rust implementation is wrong, all of them silent:
//!
//!   * `str(timedelta)` is NOT a simple signed H:MM:SS. Python normalizes a negative duration to
//!     a negative *day* count plus a positive time-of-day, so `timedelta(microseconds=-3)` prints
//!     `-1 day, 23:59:59.999997`. Formatting the absolute value with a leading `-` gives
//!     `-0:00:00.000003`, which is a different string for the same instant.
//!   * Microseconds are printed only when non-zero, and always as exactly 6 digits.
//!   * `typecast_timestamp` returns a **date** (not a datetime) when the input has no space in it,
//!     which changes what downstream attribute access is even legal. See [`Parsed`].
//!
//! Everything here is pure and total; the SQLite-facing wrappers in the sibling modules turn
//! `None`/`Err` into NULL or an error the same way a raised Python exception would.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

/// Microseconds in a day — Python's `timedelta` normalization modulus.
const MICROS_PER_DAY: i64 = 86_400_000_000;
const MICROS_PER_HOUR: i64 = 3_600_000_000;
const MICROS_PER_MINUTE: i64 = 60_000_000;
const MICROS_PER_SECOND: i64 = 1_000_000;

/// What `django.db.backends.utils.typecast_timestamp` actually returns.
///
/// It returns a `datetime.date` for an input with no space (`"2026-08-05"`) and a
/// `datetime.datetime` otherwise. That distinction is load-bearing rather than cosmetic: a
/// `date` has no `.hour`, so `_sqlite_datetime_extract(lookup_type="hour", ...)` on a DateField
/// raises `AttributeError` in Django rather than returning 0 — and code that silently treated a
/// date as midnight would return 0 where Django errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parsed {
    Date(NaiveDate),
    DateTime(NaiveDateTime),
}

impl Parsed {
    pub fn date(&self) -> NaiveDate {
        match self {
            Parsed::Date(d) => *d,
            Parsed::DateTime(dt) => dt.date(),
        }
    }

    /// The time component, or `None` for a bare date — the caller decides whether that is an
    /// error (attribute access) or simply absent.
    pub fn time(&self) -> Option<NaiveTime> {
        match self {
            Parsed::Date(_) => None,
            Parsed::DateTime(dt) => Some(dt.time()),
        }
    }

    /// Python's `str(value)`: `"YYYY-MM-DD"` for a date, `"YYYY-MM-DD HH:MM:SS[.ffffff]"` for a
    /// datetime.
    pub fn py_str(&self) -> String {
        match self {
            Parsed::Date(d) => format_date(*d),
            Parsed::DateTime(dt) => format_datetime(*dt),
        }
    }
}

/// `str(datetime)` — the fractional part appears only when non-zero, and then as exactly 6 digits.
pub fn format_datetime(dt: NaiveDateTime) -> String {
    let micros = dt.time().nanosecond() / 1000;
    if micros == 0 {
        dt.format("%Y-%m-%d %H:%M:%S").to_string()
    } else {
        format!("{}.{:06}", dt.format("%Y-%m-%d %H:%M:%S"), micros)
    }
}

/// `str(date)`.
pub fn format_date(d: NaiveDate) -> String {
    d.format("%Y-%m-%d").to_string()
}

/// `time.isoformat()` — `"HH:MM:SS"`, or `"HH:MM:SS.ffffff"` when microseconds are non-zero.
/// Note this is `isoformat()`, which is what `_sqlite_datetime_cast_time` calls, not `str()`.
/// For `datetime.time` the two agree.
pub fn format_time(t: NaiveTime) -> String {
    let micros = t.nanosecond() / 1000;
    if micros == 0 {
        t.format("%H:%M:%S").to_string()
    } else {
        format!("{}.{:06}", t.format("%H:%M:%S"), micros)
    }
}

/// Python's `str(float)` (== `repr(float)` since Python 3): the shortest digit string that
/// round-trips, in fixed notation for decimal exponents -4..=15 and `d[.ddd]e±XX` (at least two
/// exponent digits, an explicit sign) outside it, with `.0` on an integral fixed value and
/// `inf` / `-inf` / `nan` spelled lower-case.
///
/// Rust's `{}` never uses an exponent (`1e20` prints as a 21-digit integer) and `{:?}` spells it
/// `1e20`, not `1e+20`, so neither is `str(float)`; `{:e}` gives the right DIGITS (shortest
/// round-trip, the same set CPython's David Gay `repr` mode picks) and this lays them out the way
/// `float_repr_style == "short"` does. Used by `regexp` to reproduce Django's `str(string)`
/// coercion of a REAL subject (expert review 2026-11-07 #25).
pub fn py_float_str(f: f64) -> String {
    if f.is_nan() {
        return "nan".to_owned();
    }
    if f.is_infinite() {
        return if f < 0.0 { "-inf" } else { "inf" }.to_owned();
    }
    let neg = f.is_sign_negative();
    if f == 0.0 {
        return if neg { "-0.0" } else { "0.0" }.to_owned();
    }
    // `{:e}` of a finite non-zero f64: `[-]d[.ddd]e[-]X`.
    let sci = format!("{:e}", f.abs());
    let (mantissa, exp) = sci.split_once('e').expect("LowerExp always has an exponent");
    let exp: i32 = exp.parse().expect("LowerExp exponent is an integer");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();

    let mut out = String::with_capacity(digits.len() + 8);
    if neg {
        out.push('-');
    }
    if (-4..16).contains(&exp) {
        if exp >= 0 {
            let int_len = exp as usize + 1;
            if digits.len() <= int_len {
                out.push_str(&digits);
                out.extend(std::iter::repeat_n('0', int_len - digits.len()));
                out.push_str(".0");
            } else {
                out.push_str(&digits[..int_len]);
                out.push('.');
                out.push_str(&digits[int_len..]);
            }
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-exp - 1) as usize));
            out.push_str(&digits);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.unsigned_abs()));
    }
    out
}

/// Python's `str(timedelta)`.
///
/// CPython normalizes a `timedelta` so that `0 <= microseconds < 1_000_000`,
/// `0 <= seconds < 86400`, and all the sign lives in `days`. The printed form is
/// `[-]D day[s], H:MM:SS[.ffffff]` with the day part omitted when days == 0, and the hour
/// **not** zero-padded.
///
/// So `-3µs` prints as `-1 day, 23:59:59.999997`, not `-0:00:00.000003`. Django parses these back
/// with `django.utils.dateparse.parse_duration`, whose regex expects exactly this shape.
pub fn format_timedelta(total_micros: i64) -> String {
    // Floor division / modulo, matching Python's `divmod` on negatives (Rust's `/` truncates
    // toward zero and `%` takes the sign of the dividend, which would give the wrong day count).
    let days = total_micros.div_euclid(MICROS_PER_DAY);
    let rem = total_micros.rem_euclid(MICROS_PER_DAY);

    let hours = rem / MICROS_PER_HOUR;
    let minutes = (rem % MICROS_PER_HOUR) / MICROS_PER_MINUTE;
    let seconds = (rem % MICROS_PER_MINUTE) / MICROS_PER_SECOND;
    let micros = rem % MICROS_PER_SECOND;

    let mut out = String::new();
    if days != 0 {
        // Python pluralizes on the day COUNT, so -1 is "-1 day" and -2 is "-2 days".
        let unit = if days == 1 || days == -1 { "day" } else { "days" };
        out.push_str(&format!("{days} {unit}, "));
    }
    out.push_str(&format!("{hours}:{minutes:02}:{seconds:02}"));
    if micros != 0 {
        out.push_str(&format!(".{micros:06}"));
    }
    out
}

/// `django.db.backends.utils.typecast_time`.
///
/// Deliberately permissive in the same way Python's is: it splits on `:` and pads the fractional
/// part out to 6 digits with `(microseconds + "000000")[:6]`, so `"12:00:00.5"` is 500000µs, not
/// 5µs. Truncating rather than rounding is also Python's behaviour for >6 digits.
pub fn typecast_time(s: &str) -> Option<NaiveTime> {
    if s.is_empty() {
        return None;
    }
    let mut parts = s.splitn(3, ':');
    let hour: u32 = parts.next()?.trim().parse().ok()?;
    let minute: u32 = parts.next()?.trim().parse().ok()?;
    let sec_part = parts.next()?;

    let (seconds, micros) = split_fractional_seconds(sec_part)?;
    NaiveTime::from_hms_micro_opt(hour, minute, seconds, micros)
}

/// `django.db.backends.utils.typecast_date`.
pub fn typecast_date(s: &str) -> Option<NaiveDate> {
    if s.is_empty() {
        return None;
    }
    let mut parts = s.split('-');
    let year: i32 = parts.next()?.trim().parse().ok()?;
    let month: u32 = parts.next()?.trim().parse().ok()?;
    let day: u32 = parts.next()?.trim().parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    // Python's `datetime.date` spans years 1..=9999 and raises ValueError outside it (which the
    // callers turn into NULL), so anything else is "unparseable" here too. chrono accepts about
    // +-262143 years, and its `+`/`-` panic near that edge (expert review 2026-10-12 #1).
    if !(1..=9999).contains(&year) {
        return None;
    }
    NaiveDate::from_ymd_opt(year, month, day)
}

/// `django.db.backends.utils.typecast_timestamp`.
///
/// Faithful to two quirks that look like bugs and are not:
///   * No space in the input ⇒ a **date**, via `typecast_date`.
///   * Any timezone suffix on the TIME part is discarded, not applied — Python splits the time at
///     the first `-` or `+` and throws the remainder away ("does NOT store time zone information").
pub fn typecast_timestamp(s: &str) -> Option<Parsed> {
    if s.is_empty() {
        return None;
    }
    if !s.contains(' ') {
        return typecast_date(s).map(Parsed::Date);
    }

    let mut halves = s.splitn(2, ' ');
    let d = halves.next()?;
    let t = halves.next()?;

    // Strip (and discard) the offset exactly as Python does: first `-`, else first `+`.
    let t = match t.find('-') {
        Some(i) => &t[..i],
        None => match t.find('+') {
            Some(i) => &t[..i],
            None => t,
        },
    };

    let date = typecast_date(d)?;

    let mut times = t.splitn(3, ':');
    let hour: u32 = times.next()?.trim().parse().ok()?;
    let minute: u32 = times.next()?.trim().parse().ok()?;
    let sec_part = times.next()?;
    let (seconds, micros) = split_fractional_seconds(sec_part)?;

    let time = NaiveTime::from_hms_micro_opt(hour, minute, seconds, micros)?;
    Some(Parsed::DateTime(date.and_time(time)))
}

/// `"07"` -> `(7, 0)`, `"07.5"` -> `(7, 500000)`, `"07.1234567"` -> `(7, 123456)`.
/// Mirrors Python's `int((microseconds + "000000")[:6])` — right-pad then truncate.
fn split_fractional_seconds(s: &str) -> Option<(u32, u32)> {
    let s = s.trim();
    let (sec_str, frac_str) = match s.split_once('.') {
        Some((a, b)) => (a, b),
        None => (s, "0"),
    };
    let seconds: u32 = sec_str.parse().ok()?;
    if !frac_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let padded: String = frac_str.chars().chain(std::iter::repeat('0')).take(6).collect();
    let micros: u32 = padded.parse().ok()?;
    Some((seconds, micros))
}

/// `split_tzname_delta` refused the offset: Django's `parse_time` guard **raised** (the offset
/// matched `time_re` but is out of range, e.g. `"10:60"`), and the exception escapes the query.
#[derive(Debug, PartialEq, Eq)]
pub struct InvalidOffset;

/// `django.db.backends.utils.split_tzname_delta` — splits `"America/New_York+05:00"` into
/// `("America/New_York", '+', "05:00")`.
///
/// Uses `rsplit` on the sign (the LAST occurrence), which matters for zone names that legitimately
/// contain one: `"Etc/GMT-5"` must not be read as zone `"Etc/GMT"` with a `-5` delta unless the
/// remainder actually parses as a time. `+` is tried before `-`, as in Django.
///
/// The guard is Django's `parse_time(offset)`, which on Python 3.11+ (Django 6.x requires 3.12)
/// accepts a bare two-digit hour through `time.fromisoformat`. That is the shape Django actually
/// sends for a zoneinfo zone with one fixed offset: `_get_timezone_name` is
/// `tz.tzname(None) or str(tz)`, and `ZoneInfo("Etc/GMT+10").tzname(None) == "-10"`, which splits
/// into `("", '-', "10:00")`; the empty name then falls back to the connection zone.
///
/// The offset comes back **as Django leaves it**: padded with `":00"` only when it has no colon,
/// which is naive — `"0530"` becomes `"0530:00"`, i.e. 530 hours. That is Django's answer, so it
/// is ours.
pub fn split_tzname_delta(
    tzname: &str,
) -> Result<(&str, Option<char>, Option<String>), InvalidOffset> {
    for sign in ['+', '-'] {
        if let Some(pos) = tzname.rfind(sign) {
            let name = &tzname[..pos];
            let offset = &tzname[pos + 1..];
            if offset.is_empty() {
                continue;
            }
            match django_parse_time(offset) {
                TimeGuard::Match => {
                    let offset = if offset.contains(':') {
                        offset.to_string()
                    } else {
                        format!("{offset}:00")
                    };
                    return Ok((name, Some(sign), Some(offset)));
                }
                TimeGuard::Raise => return Err(InvalidOffset),
                TimeGuard::NoMatch => {}
            }
        }
    }
    Ok((tzname, None, None))
}

/// The three outcomes of Django's `parse_time` that `split_tzname_delta` can tell apart.
#[derive(Debug, PartialEq, Eq)]
enum TimeGuard {
    /// Returned `None`: not a time, so the tzname is not split on this sign.
    NoMatch,
    /// Returned a `time`: split here.
    Match,
    /// Raised `ValueError` out of the `time_re` fallback (`datetime.time(hour=25, ...)`).
    Raise,
}

/// Django's `parse_time` (`django/utils/dateparse.py`) as run on CPython 3.12: try
/// `time.fromisoformat`, and on `ValueError` fall back to `time_re`, whose match is handed to
/// `datetime.time(**kw)` — which raises, uncaught, for an out-of-range field.
fn django_parse_time(s: &str) -> TimeGuard {
    if py_time_fromisoformat(s.as_bytes()) {
        return TimeGuard::Match;
    }
    match time_re(s.as_bytes()) {
        None => TimeGuard::NoMatch,
        Some((h, m, sec)) if h > 23 || m > 59 || sec > 59 => TimeGuard::Raise,
        Some(_) => TimeGuard::Match,
    }
}

/// Whether CPython 3.12's C `time.fromisoformat` accepts `s` without raising
/// (`Modules/_datetimemodule.c`: `time_fromisoformat` → `parse_isoformat_time` →
/// `parse_hh_mm_ss_ff`, then `new_timezone`'s ±24 h bound and `new_time`'s field ranges).
///
/// Ported from the C, not `_pydatetime.py`: the two disagree (C accepts `"10.5"`, the pure-Python
/// version rejects it), and CPython runs the C.
fn py_time_fromisoformat(s: &[u8]) -> bool {
    let s = s.strip_prefix(b"T").unwrap_or(s);
    if s.is_empty() {
        return false;
    }
    let tz = s
        .iter()
        .position(|&b| matches!(b, b'Z' | b'+' | b'-'))
        .unwrap_or(s.len());
    let Ok((rc, [hour, minute, second, _])) = parse_hh_mm_ss_ff(s, 0, tz) else {
        return false;
    };
    if tz == s.len() {
        // No offset, so trailing junk is an error.
        if rc != 0 {
            return false;
        }
    } else if s[tz] == b'Z' {
        if at(s, tz + 1) != 0 {
            return false;
        }
    } else {
        let Ok((0, [th, tm, ts, tus])) = parse_hh_mm_ss_ff(s, tz + 1, s.len()) else {
            return false;
        };
        let sign: i64 = if s[tz] == b'-' { -1 } else { 1 };
        let secs = sign * (th as i64 * 3600 + tm as i64 * 60 + ts as i64);
        // `tzinfo_from_isoformat_results` returns UTC when the SECONDS are zero, before
        // `new_timezone` sees the microseconds; otherwise the offset must lie strictly inside ±24 h.
        if secs != 0 && (secs * 1_000_000 + sign * tus as i64).abs() >= 86_400_000_000 {
            return false;
        }
    }
    hour <= 23 && minute <= 59 && second <= 59
}

/// The byte at `i`, or `0` past the end — the C reads the NUL terminator (`char c = *(p++)` one
/// past a segment), and that read is what makes `"10:+05"` valid, so this is load-bearing.
fn at(s: &[u8], i: usize) -> u8 {
    s.get(i).copied().unwrap_or(0)
}

/// `parse_digits`: exactly `n` ASCII digits starting at `p`.
fn parse_digits(s: &[u8], p: usize, n: usize) -> Option<(u32, usize)> {
    let mut v = 0u32;
    for i in 0..n {
        let d = at(s, p + i).wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v * 10 + d as u32;
    }
    Some((v, p + n))
}

/// `parse_hh_mm_ss_ff` over `s[start..end]`: `HH[:MM[:SS]]` or `HH[MM[SS]]` (the separator mode is
/// fixed by the byte after the hour), then an optional `.`/`,` fraction of which at most six digits
/// are read and the rest skipped. `Ok(0)` is a clean end, `Ok(1)` trailing junk, `Err` a parse
/// failure. Returns `[hour, minute, second, microsecond]`.
fn parse_hh_mm_ss_ff(s: &[u8], start: usize, end: usize) -> Result<(u8, [u32; 4]), ()> {
    let mut vals = [0u32; 4];
    let mut p = start;
    let mut has_separator = true;
    for i in 0..3 {
        let (v, next) = parse_digits(s, p, 2).ok_or(())?;
        vals[i] = v;
        let c = at(s, next);
        p = next + 1;
        if i == 0 {
            has_separator = c == b':';
        }
        if p >= end {
            return Ok((u8::from(c != 0), vals));
        } else if has_separator && c == b':' {
            continue;
        } else if c == b'.' || c == b',' {
            break;
        } else if !has_separator {
            p -= 1;
        } else {
            return Err(());
        }
    }
    // The C falls into the fraction parse after the third component whether or not it saw a
    // `.`/`,`, so `"10:00:00:5"` reads the `5` as a fraction and is accepted.
    let to_parse = (end - p).min(6);
    let (us, mut p) = parse_digits(s, p, to_parse).ok_or(())?;
    vals[3] = us * 10u32.pow(6 - to_parse as u32);
    while at(s, p).is_ascii_digit() {
        p += 1;
    }
    Ok((u8::from(at(s, p) != 0), vals))
}

/// Django's `time_re` — `(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:[.,](\d{1,6})\d{0,6})?)?$` under
/// `re.match` — returning `(hour, minute, second)`. `$` also matches before one trailing `"\n"`,
/// as Python's does.
///
/// ASCII digits only. Python's `\d` also takes Unicode digits (`"１０:００"` matches there), but
/// Django never emits them and `int()` on the result is all this would feed.
fn time_re(s: &[u8]) -> Option<(u32, u32, u32)> {
    let s = s.strip_suffix(b"\n").unwrap_or(s);
    let digits = |p: usize, max: usize| -> Option<(u32, usize)> {
        let n = s[p..].iter().take(max).take_while(|b| b.is_ascii_digit()).count();
        if n == 0 {
            return None;
        }
        let v = s[p..p + n].iter().fold(0u32, |v, b| v * 10 + u32::from(b - b'0'));
        Some((v, p + n))
    };
    let (hour, p) = digits(0, 2)?;
    if at(s, p) != b':' {
        return None;
    }
    let (minute, p) = digits(p + 1, 2)?;
    if p == s.len() {
        return Some((hour, minute, 0));
    }
    if s[p] != b':' {
        return None;
    }
    let (second, p) = digits(p + 1, 2)?;
    if p == s.len() {
        return Some((hour, minute, second));
    }
    if !matches!(s[p], b'.' | b',') {
        return None;
    }
    let (_, p) = digits(p + 1, 6)?;
    let rest = &s[p..];
    (rest.len() <= 6 && rest.iter().all(u8::is_ascii_digit)).then_some((hour, minute, second))
}

/// The offset in microseconds that a normalized `"HH:MM"` delta represents.
pub fn offset_micros(offset: &str) -> Option<i64> {
    let mut parts = offset.splitn(2, ':');
    // `.trim()` is Python's `int()`, which strips surrounding whitespace — reachable through
    // `time_re`'s `$`, which lets a trailing `"\n"` through (`"UTC+10:00\n"`).
    let hours: i64 = parts.next()?.trim().parse().ok()?;
    let minutes: i64 = parts.next()?.trim().parse().ok()?;
    hours
        .checked_mul(MICROS_PER_HOUR)?
        .checked_add(minutes.checked_mul(MICROS_PER_MINUTE)?)
}

/// `django.utils.duration.duration_microseconds` — a timedelta as a whole number of microseconds.
pub fn duration_microseconds(dt: NaiveDateTime, other: NaiveDateTime) -> i64 {
    (dt - other).num_microseconds().unwrap_or(0)
}

/// Python's `date.isocalendar()` week number.
pub fn iso_week(d: NaiveDate) -> u32 {
    d.iso_week().week()
}

/// Python's `date.isocalendar()` year.
pub fn iso_year(d: NaiveDate) -> i32 {
    d.iso_week().year()
}

/// Python's `date.isoweekday()` — Monday = 1 … Sunday = 7.
pub fn isoweekday(d: NaiveDate) -> u32 {
    d.weekday().number_from_monday()
}

/// Python's `date.weekday()` — Monday = 0 … Sunday = 6.
pub fn weekday(d: NaiveDate) -> u32 {
    d.weekday().num_days_from_monday()
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- format_timedelta -------------------------------------------------------------------
    //
    // The values here are what CPython actually prints. The negative cases are the point of the
    // table: a "format the absolute value with a minus sign" implementation passes every positive
    // row and fails every negative one, and Django's parse_duration would then silently read the
    // wrong duration back rather than erroring.

    #[test]
    fn timedelta_matches_cpython_str() {
        let cases: &[(i64, &str)] = &[
            (0, "0:00:00"),
            (3, "0:00:00.000003"),
            (1_000_000, "0:00:01"),
            (1_500_000, "0:00:01.500000"),
            (60_000_000, "0:01:00"),
            (3_600_000_000, "1:00:00"),
            (86_400_000_000, "1 day, 0:00:00"),
            (172_800_000_000, "2 days, 0:00:00"),
            (90_061_000_000, "1 day, 1:01:01"),
            // Negatives: CPython carries the sign in `days` and keeps the time positive.
            (-3, "-1 day, 23:59:59.999997"),
            (-1_000_000, "-1 day, 23:59:59"),
            (-86_400_000_000, "-1 day, 0:00:00"),
            (-86_400_000_001, "-2 days, 23:59:59.999999"),
            (-172_800_000_000, "-2 days, 0:00:00"),
        ];
        for (micros, expected) in cases {
            assert_eq!(&format_timedelta(*micros), expected, "micros={micros}");
        }
    }

    // ---- typecast_timestamp -----------------------------------------------------------------

    #[test]
    fn timestamp_without_space_is_a_date_not_a_midnight_datetime() {
        // The distinction Django depends on: a DateField value has no time component at all.
        match typecast_timestamp("2026-08-05") {
            Some(Parsed::Date(d)) => assert_eq!(d, NaiveDate::from_ymd_opt(2026, 8, 5).unwrap()),
            other => panic!("expected a bare date, got {other:?}"),
        }
        assert!(typecast_timestamp("2026-08-05").unwrap().time().is_none());
    }

    #[test]
    fn timestamp_with_space_is_a_datetime() {
        let p = typecast_timestamp("2026-08-05 12:34:56").unwrap();
        assert_eq!(
            p,
            Parsed::DateTime(
                NaiveDate::from_ymd_opt(2026, 8, 5)
                    .unwrap()
                    .and_hms_opt(12, 34, 56)
                    .unwrap()
            )
        );
    }

    #[test]
    fn timestamp_discards_the_offset_rather_than_applying_it() {
        // Python's docstring is explicit: "does NOT store time zone information". A version that
        // APPLIED the offset would shift every value by hours and still look plausible.
        let with_offset = typecast_timestamp("2005-07-29 15:48:00.590358-05").unwrap();
        let without = typecast_timestamp("2005-07-29 15:48:00.590358").unwrap();
        assert_eq!(with_offset, without);

        let plus = typecast_timestamp("2005-07-29 09:56:00+02:00").unwrap();
        assert_eq!(plus, typecast_timestamp("2005-07-29 09:56:00").unwrap());
    }

    #[test]
    fn timestamp_fractional_seconds_are_right_padded_then_truncated() {
        // "12:00:00.5" is half a second (500000µs), NOT 5µs.
        let half = typecast_timestamp("2026-08-05 12:00:00.5").unwrap();
        assert_eq!(half.time().unwrap().nanosecond() / 1000, 500_000);

        // More than 6 digits truncates, it does not round.
        let long = typecast_timestamp("2026-08-05 12:00:00.1234567").unwrap();
        assert_eq!(long.time().unwrap().nanosecond() / 1000, 123_456);
    }

    #[test]
    fn timestamp_rejects_garbage() {
        assert!(typecast_timestamp("").is_none());
        assert!(typecast_timestamp("not a date").is_none());
        assert!(typecast_timestamp("2026-13-05").is_none());
        assert!(typecast_timestamp("2026-02-30").is_none());
        assert!(typecast_timestamp("2026-08-05 25:00:00").is_none());
    }

    // ---- typecast_time ----------------------------------------------------------------------

    #[test]
    fn time_parsing() {
        assert_eq!(
            typecast_time("12:34:56"),
            NaiveTime::from_hms_opt(12, 34, 56)
        );
        assert_eq!(
            typecast_time("12:34:56.000001"),
            NaiveTime::from_hms_micro_opt(12, 34, 56, 1)
        );
        assert_eq!(typecast_time(""), None);
        assert_eq!(typecast_time("12:34"), None, "typecast_time needs 3 parts");
        assert_eq!(typecast_time("99:00:00"), None);
    }

    // ---- formatting -------------------------------------------------------------------------

    #[test]
    fn datetime_str_omits_zero_microseconds_and_pads_non_zero_to_six() {
        let base = NaiveDate::from_ymd_opt(2026, 8, 5).unwrap();
        assert_eq!(
            format_datetime(base.and_hms_opt(1, 2, 3).unwrap()),
            "2026-08-05 01:02:03"
        );
        assert_eq!(
            format_datetime(base.and_hms_micro_opt(1, 2, 3, 7).unwrap()),
            "2026-08-05 01:02:03.000007"
        );
        assert_eq!(
            format_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap()),
            "00:00:00"
        );
        assert_eq!(
            format_time(NaiveTime::from_hms_micro_opt(0, 0, 0, 500_000).unwrap()),
            "00:00:00.500000"
        );
    }

    // ---- split_tzname_delta -----------------------------------------------------------------

    fn split(tzname: &str) -> (&str, Option<char>, Option<String>) {
        split_tzname_delta(tzname).expect("Django's parse_time does not raise on this")
    }

    fn some(sign: char, offset: &str) -> (Option<char>, Option<String>) {
        (Some(sign), Some(offset.to_string()))
    }

    #[test]
    fn tzname_delta_splitting() {
        assert_eq!(split("America/New_York"), ("America/New_York", None, None));
        assert_eq!(
            split("America/New_York+05:00"),
            ("America/New_York", Some('+'), Some("05:00".to_string()))
        );
        assert_eq!(
            split("America/New_York-03:30"),
            ("America/New_York", Some('-'), Some("03:30".to_string()))
        );
        // Un-normalized: a single-digit hour stays single-digit.
        assert_eq!(
            split("Europe/London+5:30"),
            ("Europe/London", Some('+'), Some("5:30".to_string()))
        );
    }

    #[test]
    fn a_two_digit_bare_hour_splits_with_django_s_naive_padding() {
        // Measured on Django 6.1.4 / Python 3.12.9. `time.fromisoformat` accepts a bare two-digit
        // hour from 3.11, and Django pads any colon-less offset with ":00" — so "0530" is 530
        // hours, and junk that fromisoformat still accepts ("10Z", "10.5") splits here and fails
        // later in the offset arithmetic, as Django's `int()` does.
        for (tz, name, (sign, offset)) in [
            ("-10", "", some('-', "10:00")),
            ("+14", "", some('+', "14:00")),
            ("+0530", "", some('+', "0530:00")),
            ("UTC+05", "UTC", some('+', "05:00")),
            ("Etc/GMT+10", "Etc/GMT", some('+', "10:00")),
            ("-10Z", "", some('-', "10Z:00")),
            ("UTC-10+05", "UTC-10", some('+', "05:00")),
            ("UTC+10.5", "UTC", some('+', "10.5:00")),
        ] {
            assert_eq!(split(tz), (name, sign, offset), "{tz}");
        }
    }

    #[test]
    fn a_single_digit_bare_hour_does_not_split() {
        // "5" is not ISO 8601 (an hour is two digits) and `time_re` needs a colon, so "UTC+5"
        // stays whole and Django then fails to find a zone named "UTC+5". Accepting it here would
        // make fathom answer a query Django itself errors on.
        assert_eq!(split("UTC+5"), ("UTC+5", None, None));
        assert_eq!(split("Etc/GMT-5"), ("Etc/GMT-5", None, None));
    }

    #[test]
    fn a_tzname_whose_tail_is_not_a_time_is_left_whole() {
        // The `parse_time` guard is what keeps a hyphenated zone name intact.
        assert_eq!(split("Africa/Porto-Novo"), ("Africa/Porto-Novo", None, None));
        assert_eq!(
            split("America/Port-au-Prince"),
            ("America/Port-au-Prince", None, None)
        );
    }

    #[test]
    fn an_out_of_range_offset_raises() {
        // `time_re` matches "10:60", then `datetime.time(minute=60)` raises out of Django's
        // `split_tzname_delta` — the query errors rather than the tzname staying whole.
        assert_eq!(split_tzname_delta("UTC+10:60"), Err(InvalidOffset));
    }

    #[test]
    fn parse_time_matches_django_on_python_3_12() {
        // Measured on Django 6.1.4 / CPython 3.12.9: `parse_time(s)` returning a time, returning
        // None, or raising ValueError.
        let matches = [
            "10", "05", "0530", "05:30", "5:30", "10:00:00", "1000", "10:0", "10.5", "10:00.5",
            "T10", "10Z", "10+05", "10-05:00", "10:00+01", "100000", "10:00:00,5", "053000",
            "0530.5", "10,5", "10+23:59", "10:+05", "10000000", "10:00:00:5", "10:00\n",
        ];
        let no_match = [
            "5", "100", "24", "25", "99", "1", "10+24", "10.", "10:", "T", "Z", "10Z5", "1a",
            "10\n",
        ];
        let raises = ["25:00", "10:60", "10:00:60"];
        for s in matches {
            assert_eq!(django_parse_time(s), TimeGuard::Match, "{s:?}");
        }
        for s in no_match {
            assert_eq!(django_parse_time(s), TimeGuard::NoMatch, "{s:?}");
        }
        for s in raises {
            assert_eq!(django_parse_time(s), TimeGuard::Raise, "{s:?}");
        }
    }

    #[test]
    fn offset_micros_conversion() {
        assert_eq!(offset_micros("05:00"), Some(5 * MICROS_PER_HOUR));
        assert_eq!(
            offset_micros("03:30"),
            Some(3 * MICROS_PER_HOUR + 30 * MICROS_PER_MINUTE)
        );
    }

    // ---- calendar helpers -------------------------------------------------------------------

    #[test]
    fn weekday_conventions_do_not_get_swapped() {
        // 2026-08-05 is a Wednesday. Python: weekday()==2 (Mon=0), isoweekday()==3 (Mon=1).
        let d = NaiveDate::from_ymd_opt(2026, 8, 5).unwrap();
        assert_eq!(weekday(d), 2);
        assert_eq!(isoweekday(d), 3);

        // Sunday is the case where the two conventions differ most and where Django's
        // week_day ((isoweekday % 7) + 1) is easiest to get wrong.
        let sunday = NaiveDate::from_ymd_opt(2026, 8, 9).unwrap();
        assert_eq!(weekday(sunday), 6);
        assert_eq!(isoweekday(sunday), 7);
        assert_eq!((isoweekday(sunday) % 7) + 1, 1, "Django week_day: Sunday == 1");

        let monday = NaiveDate::from_ymd_opt(2026, 8, 3).unwrap();
        assert_eq!((isoweekday(monday) % 7) + 1, 2, "Django week_day: Monday == 2");
    }

    #[test]
    fn iso_calendar_year_can_differ_from_the_calendar_year() {
        // 2027-01-01 is a Friday, in ISO week 53 of ISO year 2026. A naive `d.year()` would
        // report 2027 and the `__iso_year` lookup would silently disagree with Django.
        let d = NaiveDate::from_ymd_opt(2027, 1, 1).unwrap();
        assert_eq!(iso_year(d), 2026);
        assert_eq!(iso_week(d), 53);
    }
}

#[cfg(test)]
mod py_float_str_tests {
    use super::py_float_str;

    /// `repr(float)` as CPython 3.12 printed it (the edge cases, then a seeded random sample of bit
    /// patterns and short decimals), so the table can only agree with `py_float_str` if the digit
    /// selection AND the fixed/exponent layout match. Rust's own `{}` / `{:?}` fail the exponent
    /// rows (`1e+16`, `1e-05`, `1e+100`).
    const CPYTHON_REPR: &[&str] = &[
        "0.0", "-0.0", "1.0", "-1.0", "1.5", "0.1", "0.5", "2.25", "9.99", "100.0",
        "123456789.0", "1000000000000000.0", "9999999999999998.0", "1e+16", "1.5e+16", "1e+17",
        "1e+20", "1e+22", "1.7976931348623157e+308", "5e-324", "2.2250738585072014e-308",
        "0.0001", "0.00012345", "1e-05", "1.5e-07", "1e-10", "123456.789", "0.30000000000000004",
        "0.3333333333333333", "0.6666666666666666", "1e+100", "inf", "-inf", "4.35", "1e+23",
        "8.41e+21", "5e-05", "1.2345678901234567e+19", "-2.5e-09", "-2.5544366377813396e-110",
        "2.949134996452891e+236", "1.9120767564443592e-266", "-5.767510509558544e-23",
        "1.527803266855153e+77", "-2.408935498377368e+292", "-7.974113368794131e-77",
        "-2.05790020383236e+292", "1.1463514653956155e+76", "3.5855004792389e-123",
        "1.0621012978810707e+186", "6.492585380170163e+40", "-2.0312526894157676e+46",
        "3.0313714196943832e+100", "-2.2369147458725448e-246", "-6.700001508444422e+221",
        "-1.0906543924865614e-79", "1.4217453579137024e-93", "-6.8803811422488385e+93",
        "-2.5061699879010424e-117", "-1.1868555085867567e+58", "-1.9733286692134775e-183",
        "5.8275775360402346e-276", "-7.2625975995115e+97", "-3.18545773744437e-291", "252.9",
        "-525.0", "248.3497", "-903.9219", "-694.42517", "-728.4358", "-854.571", "304.75364",
        "851.1738", "56.513475",
    ];

    #[test]
    fn matches_cpython_repr() {
        for want in CPYTHON_REPR {
            let f: f64 = want.parse().unwrap_or_else(|_| panic!("{want} does not parse"));
            assert_eq!(&py_float_str(f), want, "f64 {f:e}");
        }
    }

    #[test]
    fn nan_is_lowercase() {
        assert_eq!(py_float_str(f64::NAN), "nan");
    }
}
