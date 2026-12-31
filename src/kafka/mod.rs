//! librdkafka adapters: the only place that touches `rdkafka`.
//!
//! [`source::KafkaSource`] feeds the capture pipeline and [`sink::KafkaSink`]
//! drains the replay pipeline. Both are built from [`ClientOptions`].

pub mod bounds;
pub mod sink;
pub mod source;

use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use anyhow::Context;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::metadata::Metadata;
use rdkafka::{ClientConfig, ClientContext};

/// How to reach the cluster.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Comma-separated `host:port` bootstrap servers.
    pub brokers: String,
    /// Extra librdkafka properties, applied in order over kscribe's defaults.
    pub properties: Vec<(String, String)>,
    /// How long to wait for metadata and offset lookups.
    pub timeout: Duration,
}

impl ClientOptions {
    /// Builds a client configuration: bootstrap servers, then `defaults`, then
    /// the user's properties, then `pinned`.
    ///
    /// The user has the last word on defaults. Pinned properties are the ones
    /// a promise of the tool rests on (never commit, never create a topic), so
    /// a properties file shared with another client cannot switch them off. A
    /// user value that is overruled is reported.
    fn config(&self, defaults: &[(&str, &str)], pinned: &[(&str, &str)]) -> ClientConfig {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", &self.brokers);
        config.set("client.id", "kscribe");
        for (name, value) in defaults {
            config.set(*name, *value);
        }
        for (name, value) in &self.properties {
            config.set(name, value);
        }
        for (name, value) in pinned {
            let theirs = self.properties.iter().rev().find(|(n, _)| n == name);
            if let Some((_, theirs)) = theirs.filter(|(_, theirs)| theirs != value) {
                tracing::warn!("ignoring `{name}={theirs}`: kscribe always uses `{name}={value}`");
            }
            config.set(*name, *value);
        }
        config
    }
}

/// Client callbacks that keep librdkafka from talking over kscribe.
///
/// Conditions that end a command are reported once, by the command itself.
/// librdkafka's own log lines are kept for `-vv`. Its asynchronous error
/// notices are remembered while connecting, so that a failed connection can be
/// explained by its cause (a refused connection, a rejected password), and
/// shown as warnings afterwards (a broker going away mid-capture, say).
#[derive(Clone, Default)]
pub(crate) struct QuietContext {
    state: Arc<ContextState>,
}

#[derive(Default)]
struct ContextState {
    /// Set once the cluster has answered a metadata request.
    connected: AtomicBool,
    /// The most recent error notice from librdkafka that names a cause, or a
    /// generic one when no other has arrived.
    last_error: Mutex<Option<String>>,
}

impl QuietContext {
    /// Call when the cluster has answered: later error notices are warnings.
    fn mark_connected(&self) {
        self.state.connected.store(true, Ordering::Relaxed);
    }

    /// Explains a failed first contact with the cluster. librdkafka reports
    /// the request as a transport failure whatever the cause; the notice it
    /// sent just before says what actually happened.
    fn unreachable(&self, brokers: &str, error: &KafkaError) -> anyhow::Error {
        let cause = self
            .state
            .last_error
            .lock()
            .ok()
            .and_then(|mut last| last.take());
        match cause {
            Some(cause) => anyhow::anyhow!("cannot reach the cluster at {brokers}: {cause}"),
            None => describe(error).context(format!("cannot reach the cluster at {brokers}")),
        }
    }
}

impl ClientContext for QuietContext {
    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        tracing::debug!(target: "librdkafka", ?level, facility, "{message}");
    }

    fn error(&self, error: KafkaError, reason: &str) {
        // Reaching the end of a partition is how a bounded capture finishes.
        // The notice arrives in two shapes; the second is what a partition
        // whose tail is a transaction marker produces.
        if matches!(error, KafkaError::PartitionEOF(_))
            || error.rdkafka_error_code() == Some(RDKafkaErrorCode::PartitionEOF)
        {
            tracing::debug!(target: "librdkafka", "{reason}");
            return;
        }
        // `capture` has to configure a consumer group it never uses. A
        // principal without permission on that group is refused when the
        // client looks up its coordinator, which changes nothing.
        if matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::GroupAuthorizationFailed)
        ) {
            tracing::debug!(target: "librdkafka", "{reason}");
            return;
        }
        // A producer that has failed for good ends the replay, and the error
        // the replay reports carries this reason.
        if matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::Fatal | RDKafkaErrorCode::GaplessGuarantee)
        ) {
            tracing::debug!(target: "librdkafka", "{reason}");
            return;
        }
        if self.state.connected.load(Ordering::Relaxed) {
            tracing::warn!(target: "librdkafka", "{reason}");
        } else {
            tracing::debug!(target: "librdkafka", "{reason}");
            // "1/1 brokers are down" follows the notice that says why the
            // last broker failed, and must not hide it.
            let generic = error.rdkafka_error_code() == Some(RDKafkaErrorCode::AllBrokersDown);
            if let Ok(mut last) = self.state.last_error.lock() {
                if last.is_none() || !generic {
                    *last = Some(reason.to_owned());
                }
            }
        }
    }
}

impl ConsumerContext for QuietContext {}

/// Describes a librdkafka error in one line.
///
/// `KafkaError` repeats its error code as its `source`, which reads twice when
/// an error chain is printed, so the chain is cut here.
pub(crate) fn describe(error: &KafkaError) -> anyhow::Error {
    anyhow::anyhow!("{error}")
}

/// The partitions of `topic` according to `metadata`; empty when the topic does
/// not exist. An error is the reason the cluster gave for not describing it.
pub(crate) fn existing_partitions(
    metadata: &Metadata,
    topic: &str,
) -> Result<Vec<i32>, RDKafkaErrorCode> {
    let Some(found) = metadata.topics().iter().find(|t| t.name() == topic) else {
        return Ok(Vec::new());
    };
    match found.error().map(RDKafkaErrorCode::from) {
        None => Ok(found.partitions().iter().map(|p| p.id()).collect()),
        Some(RDKafkaErrorCode::UnknownTopicOrPartition) => Ok(Vec::new()),
        Some(code) => Err(code),
    }
}

thread_local! {
    /// Set while a panic on this thread is expected and handled.
    static PANIC_IS_HANDLED: Cell<bool> = const { Cell::new(false) };
}

/// Runs `f`, turning a panic into `None` without the usual panic message.
///
/// Used only around calls into `rdkafka` that are known to panic on data a
/// broker can legitimately hold. Panics anywhere else are reported as usual.
pub(crate) fn catch_quietly<T>(f: impl FnOnce() -> T) -> Option<T> {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let default = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if !PANIC_IS_HANDLED.with(Cell::get) {
                default(info);
            }
        }));
    });
    PANIC_IS_HANDLED.with(|flag| flag.set(true));
    let result = panic::catch_unwind(AssertUnwindSafe(f));
    PANIC_IS_HANDLED.with(|flag| flag.set(false));
    result.ok()
}

/// Reads librdkafka properties from a file of `name=value` lines.
///
/// Blank lines and lines starting with `#` are skipped. This is where
/// credentials belong, rather than on the command line where other users of
/// the machine can see them.
pub fn load_properties_file(path: &Path) -> anyhow::Result<Vec<(String, String)>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading properties file {}", path.display()))?;
    parse_properties(&text).with_context(|| format!("in properties file {}", path.display()))
}

fn parse_properties(text: &str) -> anyhow::Result<Vec<(String, String)>> {
    let mut properties = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, value)) = line.split_once('=') else {
            anyhow::bail!("line {}: expected `name=value`", index + 1);
        };
        let name = name.trim();
        if name.is_empty() {
            anyhow::bail!("line {}: expected `name=value`", index + 1);
        }
        properties.push((name.to_owned(), value.trim().to_owned()));
    }
    Ok(properties)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn an_expected_panic_becomes_none_and_others_values_pass_through() {
        assert_eq!(catch_quietly(|| 7), Some(7));
        let caught: Option<u8> = catch_quietly(|| panic!("expected in this test"));
        assert_eq!(caught, None);
        assert_eq!(catch_quietly(|| "still works"), Some("still works"));
    }

    #[test]
    fn a_failed_first_contact_is_explained_by_the_last_notice() {
        let transport = KafkaError::MetadataFetch(RDKafkaErrorCode::BrokerTransportFailure);
        let context = QuietContext::default();

        // Nothing known yet: fall back to the error itself.
        let plain = format!("{:#}", context.unreachable("k:9092", &transport));
        assert!(
            plain.contains("cannot reach the cluster at k:9092"),
            "{plain}"
        );

        context.error(
            KafkaError::Global(RDKafkaErrorCode::Authentication),
            "SASL authentication error: Invalid username or password",
        );
        let explained = format!("{:#}", context.unreachable("k:9092", &transport));
        assert_eq!(
            explained,
            "cannot reach the cluster at k:9092: SASL authentication error: \
             Invalid username or password"
        );
    }

    #[test]
    fn a_generic_notice_never_hides_the_specific_one() {
        let transport = KafkaError::MetadataFetch(RDKafkaErrorCode::BrokerTransportFailure);
        let all_down = || KafkaError::Global(RDKafkaErrorCode::AllBrokersDown);
        let context = QuietContext::default();

        // The order librdkafka uses: why the broker failed, then that it was
        // the last one.
        context.error(
            KafkaError::Global(RDKafkaErrorCode::Authentication),
            "SASL authentication error: Invalid username or password",
        );
        context.error(all_down(), "1/1 brokers are down");
        assert_eq!(
            format!("{:#}", context.unreachable("k:9092", &transport)),
            "cannot reach the cluster at k:9092: SASL authentication error: \
             Invalid username or password"
        );

        // Alone, the generic notice is still better than nothing, and a
        // specific one that follows replaces it.
        context.error(all_down(), "1/1 brokers are down");
        assert_eq!(
            format!("{:#}", context.unreachable("k:9092", &transport)),
            "cannot reach the cluster at k:9092: 1/1 brokers are down"
        );
        context.error(all_down(), "1/1 brokers are down");
        context.error(
            KafkaError::Global(RDKafkaErrorCode::BrokerTransportFailure),
            "Connection refused",
        );
        assert_eq!(
            format!("{:#}", context.unreachable("k:9092", &transport)),
            "cannot reach the cluster at k:9092: Connection refused"
        );
    }

    #[test]
    fn properties_file_syntax() {
        let parsed = parse_properties(
            "# cluster access\n\
             security.protocol = SASL_SSL\n\
             \n\
             sasl.password=p=ss word\n",
        )
        .unwrap();
        assert_eq!(
            parsed,
            vec![
                ("security.protocol".to_owned(), "SASL_SSL".to_owned()),
                ("sasl.password".to_owned(), "p=ss word".to_owned()),
            ]
        );
    }

    #[test]
    fn properties_file_errors_name_the_line() {
        let err = parse_properties("a=b\nnot a property\n").unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
        assert!(parse_properties("=value").is_err());
    }

    /// The README promises these; a change of build features must not drop them.
    #[test]
    fn librdkafka_is_built_with_tls_sasl_and_every_codec() {
        let features = ClientConfig::new()
            .create_native_config()
            .unwrap()
            .get("builtin.features")
            .unwrap();
        for feature in [
            "ssl",
            "sasl_plain",
            "sasl_scram",
            "sasl_oauthbearer",
            "gzip",
            "snappy",
            "lz4",
            "zstd",
        ] {
            assert!(
                features.split(',').any(|f| f == feature),
                "librdkafka lacks `{feature}`; it has: {features}"
            );
        }
    }

    #[test]
    fn user_properties_override_defaults() {
        let options = ClientOptions {
            brokers: "localhost:9092".into(),
            properties: vec![("enable.idempotence".into(), "false".into())],
            timeout: Duration::from_secs(1),
        };
        let config = options.config(&[("enable.idempotence", "true"), ("acks", "all")], &[]);
        assert_eq!(config.get("enable.idempotence"), Some("false"));
        assert_eq!(config.get("acks"), Some("all"));
        assert_eq!(config.get("bootstrap.servers"), Some("localhost:9092"));
    }

    #[test]
    fn pinned_properties_win_over_the_users() {
        let options = ClientOptions {
            brokers: "localhost:9092".into(),
            properties: vec![
                ("enable.auto.commit".into(), "true".into()),
                ("linger.ms".into(), "50".into()),
            ],
            timeout: Duration::from_secs(1),
        };
        let config = options.config(
            &[("linger.ms", "5")],
            &[
                ("enable.auto.commit", "false"),
                ("allow.auto.create.topics", "false"),
            ],
        );
        assert_eq!(config.get("enable.auto.commit"), Some("false"));
        assert_eq!(config.get("allow.auto.create.topics"), Some("false"));
        assert_eq!(config.get("linger.ms"), Some("50"));
    }
}
