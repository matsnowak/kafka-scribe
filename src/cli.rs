//! Command-line interface: argument parsing and the glue around the engine.

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use anyhow::{bail, Context};
use clap::{Args, CommandFactory, Parser, Subcommand, ValueEnum};
use kafka_scribe::capture::{capture, CaptureEnd, CaptureOptions};
use kafka_scribe::filter::{parse_key_value, Filter};
use kafka_scribe::kafka::sink::KafkaSink;
use kafka_scribe::kafka::source::{KafkaSource, SourceOptions};
use kafka_scribe::kafka::{load_properties_file, ClientOptions};
use kafka_scribe::position::{format_duration, parse_duration, Position};
use kafka_scribe::record::Header;
use kafka_scribe::replay::{
    replay, DryRunSink, Pace, Partitioning, ReplayEnd, ReplayOptions, ReplaySummary, Timestamps,
};
use kafka_scribe::stats;
use regex::bytes::Regex;
use tokio::io::{AsyncBufRead, AsyncWrite, BufReader, BufWriter};

/// Exit status after Ctrl-C, as shells report it (128 + SIGINT).
const EXIT_INTERRUPTED: u8 = 130;

/// Record Kafka traffic to plain JSON Lines files and replay it with full fidelity.
///
/// A capture is one JSON object per message: topic, partition, offset,
/// timestamp, key, value and headers, byte for byte. Inspect and edit it with
/// grep and jq, then replay it to any topic on any cluster.
#[derive(Debug, Parser)]
#[command(
    name = "kscribe",
    version,
    propagate_version = true,
    max_term_width = 100
)]
pub struct Cli {
    #[command(subcommand)]
    command: Command,

    /// Print nothing but errors
    #[arg(short, long, global = true, help_heading = "Output")]
    quiet: bool,

    /// Print more detail; repeat for librdkafka debug logs
    #[arg(short, long, global = true, action = clap::ArgAction::Count, help_heading = "Output")]
    verbose: u8,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Record messages from a topic to a JSON Lines file
    #[command(after_help = CAPTURE_EXAMPLES)]
    Capture(CaptureArgs),
    /// Send a capture to a topic, preserving keys, headers, partitions and timestamps
    #[command(after_help = REPLAY_EXAMPLES)]
    Replay(ReplayArgs),
    /// Summarize a capture file without touching Kafka
    Stats(StatsArgs),
    /// Print a shell completion script
    #[command(after_help = "Example:\n  kscribe completions zsh > ~/.zfunc/_kscribe")]
    Completions {
        /// Shell to generate the script for
        shell: clap_complete::Shell,
    },
}

const CAPTURE_EXAMPLES: &str = "\
Examples:
  # Everything currently in the topic, to a file
  kscribe capture orders -b localhost:9092 -o orders.jsonl

  # The last 15 minutes of one customer's traffic
  kscribe capture orders -b kafka:9092 --from 15m --key-regex '^customer-42$' -o c42.jsonl

  # A time window from an incident
  kscribe capture orders -b kafka:9092 --from 2026-12-09T14:00:00Z --until 2026-12-09T14:05:00Z

  # Tail new messages into jq until Ctrl-C
  kscribe capture orders -b kafka:9092 --follow | jq -r '.value | fromjson | .status'";

const REPLAY_EXAMPLES: &str = "\
Examples:
  # Replay a capture into a staging topic, exactly as recorded
  kscribe replay orders.jsonl -b staging:9092 --topic orders

  # Replay at ten times the original speed
  kscribe replay orders.jsonl -b staging:9092 --topic orders --speed 10

  # Edit with jq on the way in
  jq -c 'select(.key == \"customer-42\")' orders.jsonl \\
    | kscribe replay - -b localhost:9092 --topic orders --timestamps now

  # Check a file without sending anything
  kscribe replay orders.jsonl --topic orders --dry-run";

#[derive(Debug, Args)]
struct ConnectionArgs {
    /// Bootstrap servers, comma-separated
    #[arg(
        short,
        long,
        env = "KSCRIBE_BROKERS",
        value_name = "HOST:PORT",
        help_heading = "Connection"
    )]
    brokers: Option<String>,

    /// librdkafka property, e.g. -X security.protocol=SASL_SSL (repeatable)
    #[arg(
        short = 'X',
        long = "property",
        value_name = "NAME=VALUE",
        value_parser = parse_key_value,
        help_heading = "Connection"
    )]
    properties: Vec<(String, String)>,

    /// File of librdkafka properties (name=value per line); keep credentials here
    #[arg(
        short = 'F',
        long,
        env = "KSCRIBE_CONFIG_FILE",
        value_name = "PATH",
        help_heading = "Connection"
    )]
    config_file: Option<PathBuf>,

    /// How long to wait for the cluster to answer metadata requests
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "10s",
        value_parser = parse_duration,
        help_heading = "Connection"
    )]
    timeout: Duration,
}

impl ConnectionArgs {
    /// Properties from the file first, then `-X`, so the command line wins.
    fn client_options(&self) -> anyhow::Result<ClientOptions> {
        let Some(brokers) = self.brokers.clone() else {
            bail!("no brokers given; pass --brokers or set KSCRIBE_BROKERS");
        };
        let mut properties = match &self.config_file {
            Some(path) => load_properties_file(path)?,
            None => Vec::new(),
        };
        properties.extend(self.properties.iter().cloned());
        Ok(ClientOptions {
            brokers,
            properties,
            timeout: self.timeout,
        })
    }
}

#[derive(Debug, Args)]
struct CaptureArgs {
    /// Topic to record
    topic: String,

    #[command(flatten)]
    connection: ConnectionArgs,

    /// File to write; standard output when omitted or `-`
    #[arg(short, long, value_name = "PATH")]
    output: Option<PathBuf>,

    /// Overwrite the output file if it exists
    #[arg(long)]
    force: bool,

    /// Where to start: beginning, end, an RFC 3339 time, epoch milliseconds, or an age like
    /// 15m [default: beginning, or end with --follow]
    #[arg(long, value_name = "POSITION")]
    from: Option<String>,

    /// Where to stop: end, an RFC 3339 time, epoch milliseconds, or an age like 5m
    /// [default: end, the end of the topic when the capture starts]
    #[arg(long, value_name = "POSITION", conflicts_with = "follow")]
    until: Option<String>,

    /// Keep recording new messages until interrupted
    #[arg(short, long)]
    follow: bool,

    /// Stop after recording this many messages
    #[arg(short = 'n', long, value_name = "N")]
    count: Option<u64>,

    /// Partitions to read, comma-separated [default: all]
    #[arg(short, long, value_name = "N", value_delimiter = ',')]
    partitions: Option<Vec<i32>>,

    /// Keep only messages whose key matches this regular expression
    #[arg(short, long, value_name = "REGEX", help_heading = "Filters")]
    key_regex: Option<Regex>,

    /// Keep only messages whose value matches this regular expression
    #[arg(long, value_name = "REGEX", help_heading = "Filters")]
    value_regex: Option<Regex>,

    /// Keep only messages carrying this header (repeatable)
    #[arg(
        long = "header",
        value_name = "NAME=VALUE",
        value_parser = parse_key_value,
        help_heading = "Filters"
    )]
    headers: Vec<(String, String)>,
}

#[derive(Debug, Args)]
struct ReplayArgs {
    /// Capture file to send; `-` reads standard input
    input: PathBuf,

    /// Topic to send to; it must already exist
    #[arg(short, long, value_name = "TOPIC")]
    topic: String,

    #[command(flatten)]
    connection: ConnectionArgs,

    /// Partition for each message: the recorded one, or chosen from the key
    #[arg(long, value_enum, default_value_t, value_name = "MODE")]
    partition: PartitionMode,

    /// Timestamp for each message: the recorded one, the time of sending, or the recorded ones moved to start now
    #[arg(long, value_enum, default_value_t, value_name = "MODE")]
    timestamps: TimestampMode,

    /// Keep the recorded spacing between messages, sped up by this factor (1 = real time)
    #[arg(long, value_name = "FACTOR", conflicts_with = "rate", value_parser = parse_positive)]
    speed: Option<f64>,

    /// Send at a fixed rate, in messages per second
    #[arg(long, value_name = "N", value_parser = parse_positive)]
    rate: Option<f64>,

    /// Append a header to every message (repeatable)
    #[arg(long = "add-header", value_name = "NAME=VALUE", value_parser = parse_key_value)]
    add_headers: Vec<(String, String)>,

    /// Stop after sending this many messages
    #[arg(short = 'n', long, value_name = "N")]
    count: Option<u64>,

    /// Read and validate the capture, but send nothing and contact no broker
    #[arg(long)]
    dry_run: bool,
}

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
enum PartitionMode {
    /// The partition the message was recorded from
    #[default]
    Original,
    /// The partition a Java producer would pick for the key (murmur2)
    Key,
}

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
enum TimestampMode {
    /// The timestamp the message was recorded with
    #[default]
    Original,
    /// The time the message is sent
    Now,
    /// The recorded timestamps, moved so the first message in the file that has one gets the time the replay starts and the rest keep their distance from it, whatever the sending speed
    Shift,
}

#[derive(Debug, Args)]
struct StatsArgs {
    /// Capture file to summarize; `-` reads standard input
    input: PathBuf,

    /// Print the summary as JSON
    #[arg(long)]
    json: bool,

    /// How many of the most frequent keys to list
    #[arg(long, value_name = "N", default_value_t = 5)]
    top_keys: usize,
}

fn parse_positive(arg: &str) -> Result<f64, String> {
    match arg.parse::<f64>() {
        Ok(number) if number.is_finite() && number > 0.0 => Ok(number),
        _ => Err("expected a number greater than zero".to_owned()),
    }
}

impl Cli {
    /// The log filter implied by `-q` / `-v`, unless `RUST_LOG` overrides it.
    pub fn log_filter(&self) -> &'static str {
        match (self.quiet, self.verbose) {
            (true, _) => "error",
            (false, 0) => "warn",
            (false, 1) => "warn,kafka_scribe=debug,kscribe=debug",
            (false, _) => "debug",
        }
    }

    /// Runs the selected command and maps its outcome to an exit status.
    pub async fn run(self) -> ExitCode {
        let reporter = Reporter {
            quiet: self.quiet,
            verbose: self.verbose > 0,
        };
        let outcome = match self.command {
            Command::Capture(args) => run_capture(args, reporter).await,
            Command::Replay(args) => run_replay(args, reporter).await,
            Command::Stats(args) => run_stats(args).await,
            Command::Completions { shell } => {
                clap_complete::generate(
                    shell,
                    &mut Cli::command(),
                    "kscribe",
                    &mut std::io::stdout(),
                );
                Ok(ExitCode::SUCCESS)
            }
        };
        outcome.unwrap_or_else(|error| {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        })
    }
}

/// Human-facing progress notes, always on standard error so that standard
/// output stays clean for the capture itself.
#[derive(Debug, Clone, Copy)]
struct Reporter {
    quiet: bool,
    verbose: bool,
}

impl Reporter {
    fn note(&self, message: impl AsRef<str>) {
        if !self.quiet {
            eprintln!("{}", message.as_ref());
        }
    }

    fn detail(&self, message: impl AsRef<str>) {
        if self.verbose && !self.quiet {
            eprintln!("{}", message.as_ref());
        }
    }
}

async fn run_capture(args: CaptureArgs, reporter: Reporter) -> anyhow::Result<ExitCode> {
    let client = args.connection.client_options()?;
    let now = SystemTime::now();
    let from = match &args.from {
        Some(text) => Position::parse(text, now).context("--from")?,
        None if args.follow => Position::End,
        None => Position::Beginning,
    };
    let until = match &args.until {
        Some(text) => Position::parse(text, now).context("--until")?,
        None => Position::End,
    };
    if until == Position::Beginning {
        bail!("--until beginning would capture nothing");
    }

    let options = CaptureOptions {
        filter: Filter {
            key: args.key_regex,
            value: args.value_regex,
            headers: args
                .headers
                .into_iter()
                .map(|(name, value)| (name, value.into_bytes()))
                .collect(),
        },
        count: args.count,
    };
    let source_options = SourceOptions {
        topic: args.topic.clone(),
        partitions: args.partitions,
        from,
        until,
        follow: args.follow,
    };

    // Connect before creating the output, so a typo in the topic name does
    // not leave an empty file behind.
    let mut source =
        tokio::task::block_in_place(|| KafkaSource::connect(&client, &source_options))?;
    for plan in source.plan() {
        reporter.detail(match plan.stop {
            Some(stop) => format!(
                "{}[{}]: offsets {}..{}",
                args.topic, plan.partition, plan.start, stop
            ),
            None => format!(
                "{}[{}]: from offset {}",
                args.topic, plan.partition, plan.start
            ),
        });
    }
    if args.follow {
        reporter.note(format!("following `{}`; press Ctrl-C to stop", args.topic));
    }

    let (mut out, destination) = open_output(args.output.as_deref(), args.force).await?;
    let summary = capture(&mut source, &mut out, &options, shutdown_signal()).await?;

    let mut line = format!(
        "captured {} from {} of `{}` in {}",
        plural(summary.written, "message"),
        plural(summary.partitions.len() as u64, "partition"),
        args.topic,
        format_elapsed(summary.elapsed),
    );
    if let Some(destination) = destination {
        line.push_str(&format!(
            " -> {destination} ({})",
            format_bytes(summary.bytes)
        ));
    }
    if !options.filter.is_empty() {
        line.push_str(&format!("; {} scanned", group_digits(summary.scanned)));
    }
    let interrupted = summary.end == CaptureEnd::Interrupted;
    if interrupted {
        line.push_str(" (interrupted)");
    }
    reporter.note(line);
    // Interrupting `--follow` is how it is meant to end. Interrupting a
    // bounded capture leaves it incomplete, and scripts must be able to tell.
    if interrupted && !args.follow {
        return Ok(ExitCode::from(EXIT_INTERRUPTED));
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_replay(args: ReplayArgs, reporter: Reporter) -> anyhow::Result<ExitCode> {
    let options = ReplayOptions {
        pace: match (args.speed, args.rate) {
            (Some(factor), _) => Pace::Speed(factor),
            (None, Some(rate)) => Pace::Rate(rate),
            (None, None) => Pace::Max,
        },
        partitioning: match args.partition {
            PartitionMode::Original => Partitioning::Original,
            PartitionMode::Key => Partitioning::Key,
        },
        timestamps: match args.timestamps {
            TimestampMode::Original => Timestamps::Original,
            TimestampMode::Now => Timestamps::Now,
            TimestampMode::Shift => Timestamps::Shift,
        },
        add_headers: args
            .add_headers
            .iter()
            .map(|(name, value)| Header::text(name.as_str(), value.as_str()))
            .collect(),
        count: args.count,
    };

    let summary = if args.dry_run {
        let input = open_input(&args.input).await?;
        replay(
            input,
            &mut DryRunSink::default(),
            &options,
            shutdown_signal(),
        )
        .await?
    } else {
        let client = args.connection.client_options()?;
        let mut sink = tokio::task::block_in_place(|| KafkaSink::connect(&client, &args.topic))?;
        reporter.detail(format!(
            "`{}` has {}",
            args.topic,
            plural(sink.partition_count() as u64, "partition")
        ));
        let input = open_input(&args.input).await?;
        replay(input, &mut sink, &options, shutdown_signal()).await?
    };

    report_replay(&args, &summary, reporter)
}

fn report_replay(
    args: &ReplayArgs,
    summary: &ReplaySummary,
    reporter: Reporter,
) -> anyhow::Result<ExitCode> {
    let elapsed = format_elapsed(summary.elapsed);
    if args.dry_run {
        if summary.end == ReplayEnd::Interrupted {
            reporter.note(format!(
                "dry run interrupted after {}; nothing was sent",
                plural(summary.sent, "message")
            ));
            return Ok(ExitCode::from(EXIT_INTERRUPTED));
        }
        reporter.note(format!(
            "dry run: {} would be sent to `{}`; nothing was sent",
            plural(summary.sent, "message"),
            args.topic
        ));
        return Ok(ExitCode::SUCCESS);
    }
    match summary.end {
        ReplayEnd::DeliveryFailed => bail!(
            "{} delivered to `{}`, {} failed: {}",
            group_digits(summary.report.delivered),
            args.topic,
            group_digits(summary.report.failed),
            summary
                .report
                .first_error
                .as_deref()
                .unwrap_or("unknown error")
        ),
        ReplayEnd::Interrupted => {
            reporter.note(format!(
                "interrupted: replayed {} to `{}` in {elapsed}",
                plural(summary.report.delivered, "message"),
                args.topic
            ));
            Ok(ExitCode::from(EXIT_INTERRUPTED))
        }
        ReplayEnd::InputExhausted | ReplayEnd::CountReached => {
            reporter.note(format!(
                "replayed {} to `{}` in {elapsed}",
                plural(summary.report.delivered, "message"),
                args.topic
            ));
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn run_stats(args: StatsArgs) -> anyhow::Result<ExitCode> {
    let input = open_input(&args.input).await?;
    let report = stats::collect(input, args.top_keys).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", report.render_text());
    }
    Ok(ExitCode::SUCCESS)
}

type Input = Box<dyn AsyncBufRead + Unpin + Send>;
type Output = Box<dyn AsyncWrite + Unpin + Send>;

fn is_stdio(path: &Path) -> bool {
    path.as_os_str() == "-"
}

async fn open_input(path: &Path) -> anyhow::Result<Input> {
    if is_stdio(path) {
        if std::io::stdin().is_terminal() {
            bail!("refusing to read a capture from the terminal; pass a file or pipe one in");
        }
        return Ok(Box::new(BufReader::new(tokio::io::stdin())));
    }
    let file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("opening {}", path.display()))?;
    Ok(Box::new(BufReader::new(file)))
}

/// Opens the capture destination. Returns the writer and, for a file, its
/// display name.
///
/// Captures can hold production data, so files are created readable by the
/// owner only, and an existing file is not overwritten unless `force` is set.
///
/// On Unix a forced overwrite never writes through a symbolic link and never
/// changes the mode of a special file. A regular file or a link is replaced
/// by a new file with mode 0600. A FIFO or a device is opened as it is.
async fn open_output(path: Option<&Path>, force: bool) -> anyhow::Result<(Output, Option<String>)> {
    let Some(path) = path.filter(|path| !is_stdio(path)) else {
        return Ok((Box::new(BufWriter::new(tokio::io::stdout())), None));
    };
    let file = if force {
        open_forced(path).await?
    } else {
        create_exclusive(path).await?
    };
    Ok((
        Box::new(BufWriter::new(file)),
        Some(path.display().to_string()),
    ))
}

/// Creates `path`, failing if anything exists there. The mode is 0600.
async fn create_exclusive(path: &Path) -> anyhow::Result<tokio::fs::File> {
    let mut open = tokio::fs::OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    open.mode(0o600);
    open.open(path).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            anyhow::anyhow!(
                "{} already exists; pass --force to overwrite it",
                path.display()
            )
        } else {
            anyhow::Error::new(error).context(format!("creating {}", path.display()))
        }
    })
}

#[cfg(not(unix))]
async fn open_forced(path: &Path) -> anyhow::Result<tokio::fs::File> {
    tokio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .await
        .with_context(|| format!("creating {}", path.display()))
}

#[cfg(unix)]
async fn open_forced(path: &Path) -> anyhow::Result<tokio::fs::File> {
    // A name can appear between the look and the create. Go round once more.
    for _ in 0..2 {
        match tokio::fs::symlink_metadata(path).await {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut open = tokio::fs::OpenOptions::new();
                open.write(true).create_new(true).mode(0o600);
                match open.open(path).await {
                    Ok(file) => return Ok(file),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(error) => {
                        return Err(anyhow::Error::new(error)
                            .context(format!("creating {}", path.display())))
                    }
                }
            }
            Err(error) => {
                return Err(
                    anyhow::Error::new(error).context(format!("inspecting {}", path.display()))
                )
            }
            Ok(meta) if meta.is_file() || meta.file_type().is_symlink() => {
                return replace_file(path).await;
            }
            Ok(_) => {
                // A FIFO, a device or a directory: write to it as it is.
                return tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(path)
                    .await
                    .with_context(|| format!("creating {}", path.display()));
            }
        }
    }
    bail!(
        "creating {}: the path keeps changing while it is opened",
        path.display()
    )
}

/// Puts a new file with mode 0600 in place of the file or link at `path`.
///
/// The new file is created beside `path` and renamed onto it. The rename
/// replaces the directory entry, so a link is replaced and never followed.
#[cfg(unix)]
async fn replace_file(path: &Path) -> anyhow::Result<tokio::fs::File> {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos())
        .unwrap_or_default();
    let temporary = directory.join(format!(
        ".{name}.kscribe-{}-{nanos}.tmp",
        std::process::id()
    ));
    let mut open = tokio::fs::OpenOptions::new();
    open.write(true).create_new(true).mode(0o600);
    let file = open
        .open(&temporary)
        .await
        .with_context(|| format!("creating {}", path.display()))?;
    if let Err(error) = tokio::fs::rename(&temporary, path).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(anyhow::Error::new(error).context(format!("replacing {}", path.display())));
    }
    Ok(file)
}

/// Resolves on Ctrl-C or, on Unix, SIGTERM. Used when the two-signal task
/// below cannot be set up.
async fn single_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Returns a future that resolves on the first SIGINT or SIGTERM.
///
/// On Unix a background task owns the signal streams. A second signal ends
/// the process at once with status 130, even when the command is stuck and
/// nothing polls the returned future. If a handler cannot be installed, the
/// future reacts to the first signal only.
fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) {
            let (first, receiver) = futures::channel::oneshot::channel::<()>();
            tokio::spawn(async move {
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                }
                let _ = first.send(());
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                }
                eprintln!("interrupted again; exiting without finishing");
                std::process::exit(i32::from(EXIT_INTERRUPTED));
            });
            return futures::future::Either::Left(async move {
                let _ = receiver.await;
            });
        }
    }
    futures::future::Either::Right(single_shutdown_signal())
}

fn plural(count: u64, noun: &str) -> String {
    let suffix = if count == 1 { "" } else { "s" };
    format!("{} {noun}{suffix}", group_digits(count))
}

/// `1234567` as `1,234,567`.
fn group_digits(number: u64) -> String {
    let digits = number.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn format_elapsed(elapsed: Duration) -> String {
    if elapsed < Duration::from_secs(1) {
        format!("{}ms", elapsed.as_millis())
    } else if elapsed < Duration::from_secs(60) {
        format!("{:.1}s", elapsed.as_secs_f64())
    } else {
        format_duration(elapsed)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn command_line_definition_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn follow_and_until_conflict() {
        let err = Cli::try_parse_from([
            "kscribe", "capture", "t", "-b", "x:9092", "--follow", "--until", "5m",
        ])
        .unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn speed_and_rate_conflict_and_must_be_positive() {
        assert!(Cli::try_parse_from([
            "kscribe", "replay", "f", "-t", "t", "--speed", "2", "--rate", "5"
        ])
        .is_err());
        assert!(
            Cli::try_parse_from(["kscribe", "replay", "f", "-t", "t", "--speed", "0"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["kscribe", "replay", "f", "-t", "t", "--rate", "-1"]).is_err()
        );
    }

    #[test]
    fn bad_regex_is_a_usage_error() {
        let err = Cli::try_parse_from(["kscribe", "capture", "t", "--key-regex", "("]).unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn partitions_are_comma_separated() {
        let cli = Cli::try_parse_from(["kscribe", "capture", "t", "-p", "0,2,5"]).unwrap();
        let Command::Capture(args) = cli.command else {
            panic!("expected capture");
        };
        assert_eq!(args.partitions, Some(vec![0, 2, 5]));
    }

    #[test]
    fn number_and_size_formatting() {
        assert_eq!(group_digits(0), "0");
        assert_eq!(group_digits(999), "999");
        assert_eq!(group_digits(1_000), "1,000");
        assert_eq!(group_digits(1_234_567), "1,234,567");
        assert_eq!(plural(1, "message"), "1 message");
        assert_eq!(plural(2, "message"), "2 messages");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1536), "1.5 KiB");
        assert_eq!(format_bytes(5 * 1024 * 1024), "5.0 MiB");
        assert_eq!(format_elapsed(Duration::from_millis(420)), "420ms");
        assert_eq!(format_elapsed(Duration::from_millis(2_500)), "2.5s");
        assert_eq!(format_elapsed(Duration::from_secs(125)), "2m 5s");
    }

    async fn write_all(out: &mut Output, text: &str) {
        use tokio::io::AsyncWriteExt;
        out.write_all(text.as_bytes()).await.unwrap();
        out.flush().await.unwrap();
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_overwrite_replaces_a_regular_file_with_mode_0600() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("out.jsonl");
        std::fs::write(&path, "old old old old").unwrap();
        set_mode(&path, 0o644);
        let (mut out, _) = open_output(Some(&path), true).await.unwrap();
        write_all(&mut out, "new").await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new");
        assert_eq!(mode_of(&path), 0o600);
        let names: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(names.len(), 1, "temporary file left behind: {names:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_open_replaces_a_symbolic_link_without_following_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, "precious").unwrap();
        set_mode(&victim, 0o644);
        let path = dir.path().join("out.jsonl");
        std::os::unix::fs::symlink(&victim, &path).unwrap();
        let (mut out, _) = open_output(Some(&path), true).await.unwrap();
        write_all(&mut out, "new").await;
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "precious");
        assert_eq!(mode_of(&victim), 0o644);
        let meta = std::fs::symlink_metadata(&path).unwrap();
        assert!(meta.is_file() && !meta.file_type().is_symlink());
        assert_eq!(mode_of(&path), 0o600);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_open_replaces_a_dangling_symbolic_link() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("missing");
        let path = dir.path().join("out.jsonl");
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let (mut out, _) = open_output(Some(&path), true).await.unwrap();
        write_all(&mut out, "new").await;
        assert!(!target.exists());
        assert!(!std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new");
    }

    #[tokio::test]
    async fn existing_file_is_kept_without_force() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("out.jsonl");
        std::fs::write(&path, "keep").unwrap();
        let error = open_output(Some(&path), false).await.err().unwrap();
        assert!(
            error.to_string().contains("already exists; pass --force"),
            "{error:#}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "keep");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_open_creates_a_missing_file_with_mode_0600() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("out.jsonl");
        let (mut out, _) = open_output(Some(&path), true).await.unwrap();
        write_all(&mut out, "new").await;
        assert_eq!(mode_of(&path), 0o600);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_open_keeps_the_mode_of_a_special_file() {
        let path = Path::new("/dev/null");
        let before = mode_of(path);
        let (mut out, _) = open_output(Some(path), true).await.unwrap();
        write_all(&mut out, "bytes").await;
        assert_eq!(mode_of(path), before);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_open_of_a_directory_names_the_path() {
        let dir = tempfile::TempDir::new().unwrap();
        let error = open_output(Some(dir.path()), true).await.err().unwrap();
        assert!(
            format!("{error:#}").contains(&dir.path().display().to_string()),
            "{error:#}"
        );
    }
}
