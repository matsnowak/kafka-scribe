//! Positions in a topic, as typed on the command line (`--from`, `--until`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A point in a topic: one of its ends, or a point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    /// The oldest message still retained.
    Beginning,
    /// The end of the log at the moment the capture starts.
    End,
    /// The first message whose timestamp is at or after this instant
    /// (milliseconds since the Unix epoch).
    Timestamp(i64),
}

/// Bare numbers below this are refused as epoch milliseconds (1973-03-03).
const EARLIEST_PLAUSIBLE_MILLIS: i64 = 100_000_000_000;

/// An error parsing a [`Position`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PositionError {
    /// The text matches none of the accepted forms.
    #[error(
        "`{0}` is not a position; expected `beginning`, `end`, an RFC 3339 time \
         (2026-12-09T14:00:00Z), epoch milliseconds, or an age such as `15m`"
    )]
    Unrecognized(String),
    /// A bare number too small to be a recent time in milliseconds.
    #[error(
        "`{0}` is too small to be epoch milliseconds; for epoch seconds append `000`, \
         for an age write a unit, as in `15m`"
    )]
    NotMilliseconds(String),
}

impl Position {
    /// Parses a position relative to `now`.
    ///
    /// Accepted forms:
    /// - `beginning` (or `earliest`), `end` (or `latest`)
    /// - an RFC 3339 timestamp: `2026-12-09T14:00:00Z`, `2026-12-09 14:00:00`
    /// - epoch milliseconds: `1796824800000`
    /// - an age, meaning "this long ago": `15m`, `2h30m`, `1d`
    pub fn parse(input: &str, now: SystemTime) -> Result<Self, PositionError> {
        let text = input.trim();
        match text.to_ascii_lowercase().as_str() {
            "beginning" | "earliest" | "start" => return Ok(Self::Beginning),
            "end" | "latest" | "now" => return Ok(Self::End),
            _ => {}
        }
        if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
            return match text.parse::<i64>() {
                // Anything this small as milliseconds is in early 1973 or
                // before: almost certainly seconds, or a count of minutes.
                Ok(millis) if millis < EARLIEST_PLAUSIBLE_MILLIS => {
                    Err(PositionError::NotMilliseconds(input.to_owned()))
                }
                Ok(millis) => Ok(Self::Timestamp(millis)),
                Err(_) => Err(PositionError::Unrecognized(input.to_owned())),
            };
        }
        if let Some(millis) = parse_time(text) {
            return Ok(Self::Timestamp(millis));
        }
        if let Ok(age) = parse_duration(text) {
            let time = now.checked_sub(age).unwrap_or(UNIX_EPOCH);
            return Ok(Self::Timestamp(epoch_millis(time)));
        }
        Err(PositionError::Unrecognized(input.to_owned()))
    }
}

/// Milliseconds since the Unix epoch, saturating at zero for earlier times.
pub fn epoch_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Parses an RFC 3339 time into epoch milliseconds. A time without an offset
/// (`2026-12-09 14:00:00`) is read as UTC.
fn parse_time(text: &str) -> Option<i64> {
    if let Ok(timestamp) = text.parse::<jiff::Timestamp>() {
        return Some(timestamp.as_millisecond());
    }
    let civil = text.parse::<jiff::civil::DateTime>().ok()?;
    let zoned = civil.to_zoned_datetime(jiff::tz::TimeZone::UTC).ok()?;
    Some(zoned.timestamp().as_millisecond())
}

/// Parses a duration such as `15m`, `2h 30m`, `90s` or `1d`.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    let invalid = || format!("`{text}` is not a duration; try `30s`, `15m` or `2h 30m`");
    let span: jiff::Span = text.trim().parse().map_err(|_| invalid())?;
    let duration = span
        .to_duration(jiff::SpanRelativeTo::days_are_24_hours())
        .map_err(|_| invalid())?;
    Duration::try_from(duration).map_err(|_| invalid())
}

/// Formats a duration as `2m 5s`, to whole seconds.
pub fn format_duration(duration: Duration) -> String {
    let seconds = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    format!("{:#}", jiff::SignedDuration::from_secs(seconds))
}

/// Formats epoch milliseconds as an RFC 3339 UTC timestamp.
pub fn format_millis(millis: i64) -> String {
    match jiff::Timestamp::from_millisecond(millis) {
        Ok(timestamp) => format!("{timestamp:.3}"),
        Err(_) => format!("{millis}ms"),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn now() -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(1_796_824_800_000) // 2026-12-09T14:00:00Z
    }

    #[test]
    fn named_positions() {
        assert_eq!(Position::parse("beginning", now()), Ok(Position::Beginning));
        assert_eq!(Position::parse("Earliest", now()), Ok(Position::Beginning));
        assert_eq!(Position::parse("end", now()), Ok(Position::End));
        assert_eq!(Position::parse(" latest ", now()), Ok(Position::End));
    }

    #[test]
    fn epoch_milliseconds() {
        assert_eq!(
            Position::parse("1796824800000", now()),
            Ok(Position::Timestamp(1_796_824_800_000))
        );
    }

    #[test]
    fn a_small_bare_number_is_refused_rather_than_read_as_1970() {
        let err = Position::parse("1796824800", now()).unwrap_err(); // epoch seconds
        assert!(err.to_string().contains("append `000`"), "{err}");
        assert!(Position::parse("15", now()).is_err());
    }

    #[test]
    fn rfc3339() {
        assert_eq!(
            Position::parse("2026-12-09T14:00:00Z", now()),
            Ok(Position::Timestamp(1_796_824_800_000))
        );
        assert_eq!(
            Position::parse("2026-12-09 13:59:00", now()),
            Ok(Position::Timestamp(1_796_824_740_000))
        );
    }

    #[test]
    fn age_is_relative_to_now() {
        assert_eq!(
            Position::parse("15m", now()),
            Ok(Position::Timestamp(1_796_824_800_000 - 15 * 60 * 1000))
        );
        assert_eq!(
            Position::parse("1h 30m", now()),
            Ok(Position::Timestamp(1_796_824_800_000 - 90 * 60 * 1000))
        );
    }

    #[test]
    fn garbage_is_rejected_with_a_hint() {
        let err = Position::parse("yesterday-ish", now()).unwrap_err();
        assert!(err.to_string().contains("RFC 3339"), "{err}");
        assert!(Position::parse("", now()).is_err());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(parse_duration("2h30m"), Ok(Duration::from_secs(9_000)));
        assert_eq!(parse_duration("1d"), Ok(Duration::from_secs(86_400)));
        assert!(parse_duration("soon").is_err());
        assert!(parse_duration("-5m").is_err());
        assert_eq!(format_duration(Duration::from_secs(125)), "2m 5s");
        assert_eq!(format_duration(Duration::from_millis(900)), "0s");
    }

    #[test]
    fn formats_millis_as_rfc3339() {
        assert_eq!(format_millis(1_796_824_800_000), "2026-12-09T14:00:00.000Z");
    }
}
