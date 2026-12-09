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

/// An error parsing a [`Position`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "`{0}` is not a position; expected `beginning`, `end`, an RFC 3339 time \
     (2026-12-09T14:00:00Z), epoch milliseconds, or an age such as `15m`"
)]
pub struct PositionError(String);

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
            return text
                .parse::<i64>()
                .map(Self::Timestamp)
                .map_err(|_| PositionError(input.to_owned()));
        }
        if let Ok(time) = humantime::parse_rfc3339_weak(text) {
            return Ok(Self::Timestamp(epoch_millis(time)));
        }
        if let Ok(age) = humantime::parse_duration(text) {
            let time = now.checked_sub(age).unwrap_or(UNIX_EPOCH);
            return Ok(Self::Timestamp(epoch_millis(time)));
        }
        Err(PositionError(input.to_owned()))
    }
}

/// Milliseconds since the Unix epoch, saturating at zero for earlier times.
pub fn epoch_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Formats epoch milliseconds as an RFC 3339 UTC timestamp.
pub fn format_millis(millis: i64) -> String {
    match u64::try_from(millis) {
        Ok(ms) => {
            humantime::format_rfc3339_millis(UNIX_EPOCH + Duration::from_millis(ms)).to_string()
        }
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
    fn formats_millis_as_rfc3339() {
        assert_eq!(format_millis(1_796_824_800_000), "2026-12-09T14:00:00.000Z");
    }
}
