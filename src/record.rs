//! The capture record and its JSON Lines encoding.
//!
//! One Kafka message is one line of JSON. The encoding is lossless: every byte
//! of the key, the value and each header value survives a round trip, and so do
//! header order and duplicate header keys. See `docs/format.md` for the
//! specification.
//!
//! Byte strings are written as JSON strings when they are valid UTF-8 and as
//! base64 otherwise. A sibling `*_encoding` field marks the base64 case:
//!
//! ```json
//! {"topic":"orders","partition":0,"offset":42,"timestamp":1765274400000,"key":"user-1","value":"{\"id\":1}","headers":[{"key":"trace","value":"abc"}]}
//! {"topic":"orders","partition":1,"offset":7,"timestamp":1765274400100,"key":null,"value":"AAEC/w==","value_encoding":"base64","headers":[]}
//! ```

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::de::value::MapAccessDeserializer;
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

/// A Kafka message together with the coordinates it was read from.
///
/// `topic`, `partition`, `offset` and `timestamp` are always present in files
/// written by `kscribe capture`. They are optional so that hand-written or
/// `jq`-edited files can be replayed too.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Record {
    /// Topic the message was read from.
    pub topic: Option<String>,
    /// Partition the message was read from.
    pub partition: Option<i32>,
    /// Offset of the message within its partition.
    pub offset: Option<i64>,
    /// Message timestamp in milliseconds since the Unix epoch.
    pub timestamp: Option<i64>,
    /// Message key. `None` is a null key, which differs from an empty key.
    pub key: Option<Vec<u8>>,
    /// Message value. `None` is a tombstone, which differs from an empty value.
    pub value: Option<Vec<u8>>,
    /// Headers in the order they appear on the message. Keys may repeat.
    pub headers: Vec<Header>,
}

/// One message header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// Header key.
    pub key: String,
    /// Header value. Kafka allows a null header value.
    pub value: Option<Vec<u8>>,
}

impl Header {
    /// Builds a header with a UTF-8 value.
    pub fn text(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: Some(value.into().into_bytes()),
        }
    }
}

/// An error decoding one line of a capture file.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// The line is not a JSON object of the expected shape.
    #[error("invalid JSON: {0}")]
    Json(serde_json::Error),
    /// A field marked as base64 does not hold valid base64.
    #[error("field `{field}` is marked base64 but does not decode: {reason}")]
    Base64 {
        /// Name of the offending field.
        field: &'static str,
        /// The underlying base64 error.
        reason: base64::DecodeError,
    },
}

// The messages above already carry the underlying error's text. Exposing it
// as the error's source as well would print it twice in an error chain.
impl From<serde_json::Error> for DecodeError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl Record {
    /// Encodes the record as one line of JSON, without the trailing newline.
    pub fn to_json_line(&self) -> String {
        let (key, key_encoding) = encode_bytes(self.key.as_deref());
        let (value, value_encoding) = encode_bytes(self.value.as_deref());
        let wire = WireRecord {
            topic: self.topic.as_deref().map(Cow::Borrowed),
            partition: self.partition,
            offset: self.offset,
            timestamp: self.timestamp,
            key,
            key_encoding,
            value,
            value_encoding,
            headers: self
                .headers
                .iter()
                .map(|h| {
                    let (value, value_encoding) = encode_bytes(h.value.as_deref());
                    WireHeader {
                        key: Cow::Borrowed(&h.key),
                        value,
                        value_encoding,
                    }
                })
                .collect(),
        };
        // Serializing a struct of strings, integers and options cannot fail.
        serde_json::to_string(&wire).unwrap_or_default()
    }

    /// Decodes one line of a capture file.
    pub fn from_json_line(line: &str) -> Result<Self, DecodeError> {
        let Object(wire): Object<WireRecord<'_>> = serde_json::from_str(line)?;
        let headers = wire
            .headers
            .into_iter()
            .map(|h| {
                Ok(Header {
                    key: h.key.into_owned(),
                    value: decode_bytes("headers[].value", h.value, h.value_encoding)?,
                })
            })
            .collect::<Result<Vec<_>, DecodeError>>()?;
        Ok(Record {
            topic: wire.topic.map(Cow::into_owned),
            partition: wire.partition,
            offset: wire.offset,
            timestamp: wire.timestamp,
            key: decode_bytes("key", wire.key, wire.key_encoding)?,
            value: decode_bytes("value", wire.value, wire.value_encoding)?,
            headers,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Encoding {
    Utf8,
    Base64,
}

#[derive(Serialize, Deserialize)]
struct WireRecord<'a> {
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    topic: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partition: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    offset: Option<i64>,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(borrow, default)]
    key: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_encoding: Option<Encoding>,
    #[serde(borrow, default)]
    value: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_encoding: Option<Encoding>,
    #[serde(borrow, default, deserialize_with = "objects")]
    headers: Vec<WireHeader<'a>>,
}

#[derive(Serialize, Deserialize)]
struct WireHeader<'a> {
    #[serde(borrow)]
    key: Cow<'a, str>,
    #[serde(borrow, default)]
    value: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_encoding: Option<Encoding>,
}

/// Decodes `T` from a JSON object and from nothing else.
///
/// A derived struct decoder also accepts an array holding the fields in
/// order. The format has no such form: `[]` is not a record with a null key
/// and value, it is a mistake.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = T;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map))
            }
        }

        deserializer
            .deserialize_map(ObjectVisitor(PhantomData))
            .map(Object)
    }
}

/// Decodes a list whose items must each be a JSON object.
fn objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let items = Vec::<Object<T>>::deserialize(deserializer)?;
    Ok(items.into_iter().map(|Object(item)| item).collect())
}

fn encode_bytes(bytes: Option<&[u8]>) -> (Option<Cow<'_, str>>, Option<Encoding>) {
    match bytes {
        None => (None, None),
        Some(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => (Some(Cow::Borrowed(text)), None),
            Err(_) => (
                Some(Cow::Owned(BASE64.encode(bytes))),
                Some(Encoding::Base64),
            ),
        },
    }
}

fn decode_bytes(
    field: &'static str,
    text: Option<Cow<'_, str>>,
    encoding: Option<Encoding>,
) -> Result<Option<Vec<u8>>, DecodeError> {
    let Some(text) = text else {
        return Ok(None);
    };
    match encoding {
        None | Some(Encoding::Utf8) => Ok(Some(text.into_owned().into_bytes())),
        Some(Encoding::Base64) => BASE64
            .decode(text.as_bytes())
            .map(Some)
            .map_err(|reason| DecodeError::Base64 { field, reason }),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn sample() -> Record {
        Record {
            topic: Some("orders".into()),
            partition: Some(0),
            offset: Some(42),
            timestamp: Some(1_765_274_400_000),
            key: Some(b"user-1".to_vec()),
            value: Some(br#"{"id":1}"#.to_vec()),
            headers: vec![Header::text("trace", "abc")],
        }
    }

    #[test]
    fn text_record_is_readable_json() {
        assert_eq!(
            sample().to_json_line(),
            r#"{"topic":"orders","partition":0,"offset":42,"timestamp":1765274400000,"key":"user-1","value":"{\"id\":1}","headers":[{"key":"trace","value":"abc"}]}"#
        );
    }

    #[test]
    fn binary_value_is_base64_and_marked() {
        let record = Record {
            key: None,
            value: Some(vec![0x00, 0x01, 0x02, 0xff]),
            headers: vec![],
            ..sample()
        };
        let line = record.to_json_line();
        assert!(line.contains(r#""key":null"#), "{line}");
        assert!(
            line.contains(r#""value":"AAEC/w==","value_encoding":"base64""#),
            "{line}"
        );
        assert_eq!(Record::from_json_line(&line).unwrap(), record);
    }

    #[test]
    fn tombstone_and_empty_value_stay_distinct() {
        let tombstone = Record {
            value: None,
            ..sample()
        };
        let empty = Record {
            value: Some(vec![]),
            ..sample()
        };
        assert!(tombstone.to_json_line().contains(r#""value":null"#));
        assert!(empty.to_json_line().contains(r#""value":"""#));
        assert_eq!(
            Record::from_json_line(&tombstone.to_json_line()).unwrap(),
            tombstone
        );
        assert_eq!(
            Record::from_json_line(&empty.to_json_line()).unwrap(),
            empty
        );
    }

    #[test]
    fn headers_keep_order_duplicates_nulls_and_binary() {
        let record = Record {
            headers: vec![
                Header::text("k", "first"),
                Header {
                    key: "k".into(),
                    value: None,
                },
                Header {
                    key: "bin".into(),
                    value: Some(vec![0xde, 0xad, 0xbe, 0xef]),
                },
                Header::text("k", "last"),
            ],
            ..sample()
        };
        assert_eq!(
            Record::from_json_line(&record.to_json_line()).unwrap(),
            record
        );
    }

    #[test]
    fn a_line_never_contains_a_raw_newline() {
        let record = Record {
            key: Some(b"a\nb".to_vec()),
            value: Some(b"line1\r\nline2\0".to_vec()),
            ..sample()
        };
        let line = record.to_json_line();
        assert!(!line.contains('\n') && !line.contains('\r'));
        assert_eq!(Record::from_json_line(&line).unwrap(), record);
    }

    #[test]
    fn hand_written_minimal_line_decodes() {
        let record = Record::from_json_line(r#"{"value":"hello"}"#).unwrap();
        assert_eq!(
            record,
            Record {
                value: Some(b"hello".to_vec()),
                ..Record::default()
            }
        );
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let record =
            Record::from_json_line(r#"{"value":"x","note":"added by jq","extra":{"a":1}}"#)
                .unwrap();
        assert_eq!(record.value.as_deref(), Some(&b"x"[..]));
    }

    #[test]
    fn explicit_utf8_encoding_is_accepted() {
        let record = Record::from_json_line(r#"{"key":"k","key_encoding":"utf8"}"#).unwrap();
        assert_eq!(record.key.as_deref(), Some(&b"k"[..]));
    }

    #[test]
    fn bad_base64_names_the_field() {
        let err = Record::from_json_line(r#"{"value":"not base64!","value_encoding":"base64"}"#)
            .unwrap_err();
        assert!(err.to_string().contains("`value`"), "{err}");
    }

    #[test]
    fn non_object_line_is_an_error() {
        for line in [
            "[1,2,3]",
            "not json",
            // An array of the fields in order is not a record either, even
            // when every item has the right type or the array is empty.
            "[]",
            r#"["orders",0,1,null,"k",null,"v"]"#,
            "null",
            "\"text\"",
            "42",
        ] {
            let error = Record::from_json_line(line).err();
            assert!(error.is_some(), "accepted {line}");
        }
        let message = Record::from_json_line("[]").unwrap_err().to_string();
        assert!(message.contains("expected a JSON object"), "{message}");
    }

    #[test]
    fn a_header_must_be_an_object_too() {
        assert!(Record::from_json_line(r#"{"headers":[["trace","abc"]]}"#).is_err());
        let record = Record::from_json_line(r#"{"headers":[{"key":"trace","value":"abc"}]}"#);
        assert_eq!(record.unwrap().headers, vec![Header::text("trace", "abc")]);
    }

    fn bytes() -> impl Strategy<Value = Option<Vec<u8>>> {
        prop_oneof![
            Just(None),
            proptest::collection::vec(any::<u8>(), 0..64).prop_map(Some),
            ".{0,32}".prop_map(|s| Some(s.into_bytes())),
        ]
    }

    fn header() -> impl Strategy<Value = Header> {
        (".{0,12}", bytes()).prop_map(|(key, value)| Header { key, value })
    }

    proptest! {
        #[test]
        fn any_record_round_trips(
            topic in proptest::option::of("[a-zA-Z0-9._-]{1,20}"),
            partition in proptest::option::of(0..1024i32),
            offset in proptest::option::of(0..i64::MAX),
            timestamp in proptest::option::of(any::<i64>()),
            key in bytes(),
            value in bytes(),
            headers in proptest::collection::vec(header(), 0..5),
        ) {
            let record = Record { topic, partition, offset, timestamp, key, value, headers };
            let line = record.to_json_line();
            prop_assert!(!line.contains('\n'));
            prop_assert_eq!(Record::from_json_line(&line).unwrap(), record);
        }
    }
}
