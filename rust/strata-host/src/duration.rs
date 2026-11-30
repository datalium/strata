//! Durations in settings: a number of seconds, a string with a unit
//! (`"250ms"`, `"30s"`, `"5m"`, `"1h"`, `"30d"`), or .NET's `TimeSpan` form
//! (`"00:00:30"`, `"1.02:03:04"`, `"00:00:00.5"`), so one value reads the
//! same in both engines. A bare number is seconds here and days in .NET
//! (`design/35-Hosting-Integration.md`, "Settings keys").

use std::fmt;
use std::time::Duration;

use serde::de::{self, Deserializer, Visitor};

/// Parses `text` as a duration: a number followed by `ms`, `s`, `m`, `h` or
/// `d`, a bare number of seconds, or `[d.]hh:mm:ss[.fffffff]`.
pub(crate) fn parse(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    if text.contains(':') {
        return time_span(text).ok_or_else(|| {
            format!(
                "'{text}' is not a duration: .NET's form is [d.]hh:mm:ss[.fffffff], with hours below 24 and minutes and seconds below 60"
            )
        });
    }
    let (number, seconds_per_unit) = [
        ("ms", 0.001),
        ("s", 1.0),
        ("m", 60.0),
        ("h", 3600.0),
        ("d", 86_400.0),
    ]
    .iter()
    .find_map(|(unit, scale)| {
        text.strip_suffix(unit)
            .map(|number| (number.trim_end(), *scale))
    })
    .unwrap_or((text, 1.0));
    match number.parse::<f64>() {
        Ok(value) if value.is_finite() && value >= 0.0 => {
            Ok(Duration::from_secs_f64(value * seconds_per_unit))
        }
        _ => Err(format!(
            "'{text}' is not a duration: use a number of seconds, a number with ms, s, m, h or d, or [d.]hh:mm:ss"
        )),
    }
}

/// .NET's invariant `TimeSpan` form ("c"), not negative:
/// `[d.]hh:mm:ss[.fffffff]`. Hours are 0 to 23 and minutes and seconds 0 to
/// 59, one or two digits each; the fraction has one to seven digits.
fn time_span(text: &str) -> Option<Duration> {
    let digits = |part: &str, most: usize| {
        (!part.is_empty() && part.len() <= most && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse::<u64>().ok())
            .flatten()
    };
    let (days, clock) = match text.split_once(':') {
        Some((head, _)) if head.contains('.') => {
            let (days, _) = head.split_once('.')?;
            (digits(days, 8)?, &text[days.len() + 1..])
        }
        _ => (0, text),
    };
    let mut parts = clock.split(':');
    let (hours, minutes, rest) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let (seconds, fraction) = match rest.split_once('.') {
        Some((seconds, fraction)) => (seconds, Some(fraction)),
        None => (rest, None),
    };
    let (hours, minutes, seconds) = (digits(hours, 2)?, digits(minutes, 2)?, digits(seconds, 2)?);
    if hours > 23 || minutes > 59 || seconds > 59 {
        return None;
    }
    let nanos = match fraction {
        Some(fraction) => digits(fraction, 7)? * 10u64.pow(9 - fraction.len() as u32),
        None => 0,
    };
    let whole = days
        .checked_mul(86_400)?
        .checked_add(hours * 3600 + minutes * 60 + seconds)?;
    Some(Duration::new(whole, nanos as u32))
}

struct DurationVisitor;

impl Visitor<'_> for DurationVisitor {
    type Value = Duration;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .write_str("a number of seconds, or a string such as \"30s\", \"5m\" or \"00:00:30\"")
    }

    fn visit_u64<E: de::Error>(self, seconds: u64) -> Result<Duration, E> {
        Ok(Duration::from_secs(seconds))
    }

    fn visit_i64<E: de::Error>(self, seconds: i64) -> Result<Duration, E> {
        u64::try_from(seconds)
            .map(Duration::from_secs)
            .map_err(|_| E::custom("a duration can't be negative"))
    }

    fn visit_f64<E: de::Error>(self, seconds: f64) -> Result<Duration, E> {
        if seconds.is_finite() && seconds >= 0.0 {
            Ok(Duration::from_secs_f64(seconds))
        } else {
            Err(E::custom("a duration can't be negative"))
        }
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Duration, E> {
        parse(text).map_err(E::custom)
    }
}

/// `#[serde(deserialize_with = "duration::required")]`
pub(crate) fn required<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    deserializer.deserialize_any(DurationVisitor)
}

/// `#[serde(deserialize_with = "duration::optional")]`: `null` is none.
pub(crate) fn optional<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    struct OptionalVisitor;

    impl<'de> Visitor<'de> for OptionalVisitor {
        type Value = Option<Duration>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a duration, or null")
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            required(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptionalVisitor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_is_seconds_or_a_number_with_a_unit() {
        assert_eq!(parse("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse("1h").unwrap(), Duration::from_secs(3600));
        assert_eq!(parse("30d").unwrap(), Duration::from_secs(30 * 86_400));
        assert_eq!(parse("1.5 s").unwrap(), Duration::from_millis(1500));
        assert_eq!(parse("45").unwrap(), Duration::from_secs(45));
        assert_eq!(parse(" 0 ").unwrap(), Duration::ZERO);
        for bad in ["", "soon", "-5s", "5 weeks", "nanm"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_duration_can_be_written_as_dotnet_writes_a_time_span() {
        assert_eq!(parse("00:00:30").unwrap(), Duration::from_secs(30));
        assert_eq!(parse("01:00:00").unwrap(), Duration::from_secs(3600));
        assert_eq!(
            parse("1.02:03:04").unwrap(),
            Duration::from_secs(86_400 + 2 * 3600 + 3 * 60 + 4)
        );
        assert_eq!(parse("00:00:00.5").unwrap(), Duration::from_millis(500));
        assert_eq!(
            parse("00:00:00.0000001").unwrap(),
            Duration::from_nanos(100)
        );
        assert_eq!(
            parse("30.00:00:00").unwrap(),
            Duration::from_secs(30 * 86_400)
        );
        assert_eq!(parse(" 0:5:0 ").unwrap(), Duration::from_secs(300));
        assert_eq!(
            parse("23:59:59.9999999").unwrap(),
            Duration::new(86_399, 999_999_900)
        );
        assert_eq!(parse("00:00:00").unwrap(), Duration::ZERO);
        for bad in [
            "24:00:00",
            "00:60:00",
            "00:00:60",
            "00:30",
            "1:2:3:4",
            "-00:00:30",
            "1.:00:00",
            ".00:00:30",
            "00:00:00.",
            "00:00:00.12345678",
            "000:00:00",
            "a.00:00:00",
            "1.2.03:00:00",
            "00: 00:30",
        ] {
            let refusal = parse(bad).unwrap_err();
            assert!(
                refusal.contains("[d.]hh:mm:ss[.fffffff]"),
                "{bad}: {refusal}"
            );
        }
    }

    #[test]
    fn a_bare_number_is_seconds_not_days() {
        // .NET's TimeSpan binding reads "30" as 30 days: the one value that
        // means something else in each engine (design/35, "Settings keys").
        assert_eq!(parse("30").unwrap(), Duration::from_secs(30));
    }
}
