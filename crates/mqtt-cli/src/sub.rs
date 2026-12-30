//! Subscribe and write received messages to stdout.

use std::future::Future;
use std::pin::Pin;

use clap::Args;
use mqtt_client::{Client, ClientEvent};
use mqtt_proto::QoS;

use crate::conn::{ClientConnection, wait_connected};
use crate::error::{CliError, from_client};
use crate::format::{Format, encode_payload};
use crate::style::{color_qos_label, color_retain, color_topic};
use crate::topic::{parse_filter, parse_qos};

type SubscriptionFuture<'a> = Pin<Box<dyn Future<Output = Result<(), CliError>> + 'a>>;

enum Step {
    Subscribed(Result<(), CliError>),
    Event(Option<ClientEvent>),
}

/// Subscription arguments.
#[derive(Debug, Args)]
pub struct SubArgs {
    /// Subscription filters; accepts multiple values.
    pub filters: Vec<String>,
    /// QoS level (0/1/2).
    #[arg(long, default_value_t = 0)]
    pub qos: u8,
    /// Output format: raw, json, hex, or base64.
    #[arg(long, default_value = "raw")]
    pub format: String,
    /// Exit after receiving N messages.
    #[arg(long, value_name = "N")]
    pub count: Option<usize>,
    /// Exit successfully after this many seconds.
    #[arg(long, value_name = "S")]
    pub timeout: Option<u64>,
    /// Shared subscription group ($share/group/...).
    #[arg(long, value_name = "GROUP")]
    pub shared: Option<String>,
    /// Client identifier.
    #[arg(long, default_value = "mqtt-cli-sub")]
    pub client_id: String,
    /// Connection timeout in seconds; failures exit with code 3.
    #[arg(long, value_name = "S", default_value_t = 10)]
    pub connect_timeout: u64,
    /// TLS and authentication options for the client connection.
    #[command(flatten)]
    pub client: crate::conn::ClientOptions,
}

/// Subscribe and print received messages to stdout.
///
/// # Errors
/// Return [`CliError`] for invalid filters or connection failures.
pub async fn run(args: &SubArgs, connection: &ClientConnection) -> Result<(), CliError> {
    if args.filters.is_empty() {
        // Fail immediately rather than waiting forever with no subscriptions.
        return Err(CliError::Usage(crate::i18n::t("cli-no-filters")));
    }
    let qos = parse_qos(&args.qos.to_string())?;
    let fmt: Format = args.format.parse().map_err(|e: CliError| e)?;

    let cfg = connection.client_config(args.client_id.clone());
    let (client, mut events) = Client::connect(cfg).await.map_err(from_client)?;
    wait_connected(&mut events, args.connect_timeout).await?;

    let filters: Vec<String> = if let Some(group) = &args.shared {
        args.filters
            .iter()
            .map(|f| format!("$share/{group}/{f}"))
            .collect()
    } else {
        args.filters.clone()
    };
    for f in &filters {
        parse_filter(f)?;
    }
    // Drain events while SUBACK is pending: the broker may send retained messages
    // first, and a full client event queue would otherwise block the engine.
    let mut subscription: Option<SubscriptionFuture<'_>> =
        Some(Box::pin(subscribe_all(&client, &filters, qos)));
    let mut deadline: Option<tokio::time::Instant> = None;
    let mut subscribed = false;
    let mut received = 0usize;
    loop {
        let next = async {
            tokio::select! {
                result = async {
                    match subscription.as_mut() {
                        Some(future) => future.await,
                        None => std::future::pending().await,
                    }
                } => Step::Subscribed(result),
                event = events.recv() => Step::Event(event),
            }
        };
        let step = if let Some(d) = deadline {
            if tokio::time::Instant::now() >= d {
                break;
            }
            match tokio::time::timeout_at(d, next).await {
                Ok(step) => step,
                Err(_) => break,
            }
        } else {
            next.await
        };
        match step {
            Step::Subscribed(result) => {
                subscription = None;
                result?;
                if !subscribed {
                    subscribed = true;
                    deadline = args
                        .timeout
                        .map(|s| tokio::time::Instant::now() + tokio::time::Duration::from_secs(s));
                }
            }
            Step::Event(Some(ClientEvent::Message(m))) => {
                let line = format!(
                    "{} {} {}",
                    color_topic(m.topic.as_str()),
                    render(&m.payload, &fmt),
                    meta(m.qos, m.retain)
                );
                if !crate::output::emit_line(&line)? {
                    // A closed output pipe ends the command without panicking.
                    break;
                }
                received += 1;
                if args.count.is_some_and(|n| received >= n) {
                    break;
                }
            }
            Step::Event(Some(ClientEvent::Connected)) => {
                // Clean sessions lose all filters on disconnect; restore them while
                // continuing to drain events.
                subscription = Some(Box::pin(subscribe_all(&client, &filters, qos)));
            }
            Step::Event(Some(_)) => {}
            Step::Event(None) => {
                return Err(CliError::Connect(crate::i18n::t("cli-channel-closed")));
            }
        }
    }
    let _ = client.disconnect().await;
    Ok(())
}

pub(crate) async fn subscribe_all(
    client: &Client,
    filters: &[String],
    qos: QoS,
) -> Result<(), CliError> {
    for filter in filters {
        client.subscribe(filter, qos).await.map_err(from_client)?;
    }
    Ok(())
}

/// Clean sessions lose all filters on disconnect. Restore them within the caller's deadline.
pub(crate) async fn next_message(
    client: &Client,
    rx: &mut mqtt_client::EventReceiver,
    filters: &[String],
    qos: QoS,
) -> Result<mqtt_proto::Message, CliError> {
    while let Some(event) = rx.recv().await {
        match event {
            ClientEvent::Message(m) => return Ok(m),
            ClientEvent::Connected => subscribe_all(client, filters, qos).await?,
            _ => {}
        }
    }
    Err(CliError::Connect(crate::i18n::t("cli-channel-closed")))
}

/// Render a payload for the stdout data stream.
fn render(payload: &[u8], fmt: &Format) -> String {
    encode_payload(payload, fmt)
}

/// Render invariant QoS/retain metadata, with terminal-aware styling.
fn meta(qos: QoS, retain: bool) -> String {
    let q = color_qos_label(&format!("qos:{}", qos.bits()));
    if retain {
        format!("[{q} {}]", color_retain("retain"))
    } else {
        format!("[{q}]")
    }
}
