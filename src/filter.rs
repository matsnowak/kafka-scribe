//! Record filters applied while capturing.

use regex::bytes::Regex;

use crate::record::Record;

/// Keeps a record only when every configured condition holds.
///
/// Patterns run on raw bytes, so they work on binary keys and values as well
/// as on text. A pattern matches anywhere in the field unless anchored.
#[derive(Debug, Default, Clone)]
pub struct Filter {
    /// The key must be present and match this pattern.
    pub key: Option<Regex>,
    /// The value must be present and match this pattern.
    pub value: Option<Regex>,
    /// Each `(name, value)` pair must appear among the record's headers.
    pub headers: Vec<(String, Vec<u8>)>,
}

impl Filter {
    /// Whether the filter has no conditions and so accepts everything.
    pub fn is_empty(&self) -> bool {
        self.key.is_none() && self.value.is_none() && self.headers.is_empty()
    }

    /// Whether `record` passes every condition.
    pub fn matches(&self, record: &Record) -> bool {
        let field_matches = |pattern: &Option<Regex>, field: &Option<Vec<u8>>| match pattern {
            None => true,
            Some(pattern) => field
                .as_deref()
                .is_some_and(|bytes| pattern.is_match(bytes)),
        };
        field_matches(&self.key, &record.key)
            && field_matches(&self.value, &record.value)
            && self.headers.iter().all(|(name, value)| {
                record
                    .headers
                    .iter()
                    .any(|h| h.key == *name && h.value.as_deref() == Some(value.as_slice()))
            })
    }
}

/// Splits a `NAME=VALUE` argument at the first `=`.
pub fn parse_key_value(arg: &str) -> Result<(String, String), String> {
    match arg.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.to_owned(), value.to_owned())),
        _ => Err(format!("`{arg}` is not in NAME=VALUE form")),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::record::Header;

    fn record(key: Option<&[u8]>, value: Option<&[u8]>, headers: &[(&str, &str)]) -> Record {
        Record {
            key: key.map(<[u8]>::to_vec),
            value: value.map(<[u8]>::to_vec),
            headers: headers.iter().map(|(k, v)| Header::text(*k, *v)).collect(),
            ..Record::default()
        }
    }

    #[test]
    fn empty_filter_accepts_everything() {
        let filter = Filter::default();
        assert!(filter.is_empty());
        assert!(filter.matches(&record(None, None, &[])));
    }

    #[test]
    fn key_pattern_matches_anywhere_unless_anchored() {
        let filter = Filter {
            key: Some(Regex::new("user-1").unwrap()),
            ..Filter::default()
        };
        assert!(filter.matches(&record(Some(b"user-1"), None, &[])));
        assert!(filter.matches(&record(Some(b"user-12"), None, &[])));
        assert!(!filter.matches(&record(Some(b"user-2"), None, &[])));

        let anchored = Filter {
            key: Some(Regex::new("^user-1$").unwrap()),
            ..Filter::default()
        };
        assert!(!anchored.matches(&record(Some(b"user-12"), None, &[])));
    }

    #[test]
    fn a_null_field_never_matches_a_pattern() {
        let filter = Filter {
            key: Some(Regex::new(".*").unwrap()),
            ..Filter::default()
        };
        assert!(!filter.matches(&record(None, Some(b"v"), &[])));
    }

    #[test]
    fn value_pattern_works_on_binary() {
        let filter = Filter {
            value: Some(Regex::new(r"(?-u)\xff\x00").unwrap()),
            ..Filter::default()
        };
        assert!(filter.matches(&record(None, Some(&[1, 0xff, 0, 2]), &[])));
        assert!(!filter.matches(&record(None, Some(&[1, 2, 3]), &[])));
    }

    #[test]
    fn all_header_conditions_must_hold() {
        let filter = Filter {
            headers: vec![
                ("type".into(), b"created".to_vec()),
                ("region".into(), b"eu".to_vec()),
            ],
            ..Filter::default()
        };
        assert!(filter.matches(&record(
            None,
            None,
            &[("region", "eu"), ("type", "created")]
        )));
        assert!(!filter.matches(&record(None, None, &[("type", "created")])));
        assert!(!filter.matches(&record(
            None,
            None,
            &[("type", "created"), ("region", "us")]
        )));
    }

    #[test]
    fn duplicate_header_keys_match_on_any_occurrence() {
        let filter = Filter {
            headers: vec![("k".into(), b"second".to_vec())],
            ..Filter::default()
        };
        assert!(filter.matches(&record(None, None, &[("k", "first"), ("k", "second")])));
    }

    #[test]
    fn key_value_argument_splits_at_first_equals() {
        assert_eq!(
            parse_key_value("a=b=c"),
            Ok(("a".to_owned(), "b=c".to_owned()))
        );
        assert_eq!(parse_key_value("a="), Ok(("a".to_owned(), String::new())));
        assert!(parse_key_value("novalue").is_err());
        assert!(parse_key_value("=x").is_err());
    }
}
