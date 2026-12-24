//! Application commands and their staged-byte ownership.

use mqtt_proto::Message;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::TopicFilter;
use tokio::sync::oneshot;

use super::Client;
use crate::error::ClientError;
use crate::event::PublishResult;

/// Application-to-engine command (bounded).
pub(super) enum Command {
    Publish {
        message: Message,
        reply: oneshot::Sender<Result<PublishResult, ClientError>>,
    },
    Subscribe {
        filter: TopicFilter,
        options: SubscribeOptions,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    Unsubscribe {
        filter: TopicFilter,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
}

pub(super) struct QueuedCommand {
    pub(super) command: Command,
    pub(super) _bytes: tokio::sync::OwnedSemaphorePermit,
}

impl QueuedCommand {
    pub(super) fn into_command(self) -> Command {
        self.command
    }
}

impl Client {
    pub(super) async fn send_command(&self, command: Command) -> Result<(), ClientError> {
        let bytes = match &command {
            Command::Publish { message, .. } => message.buffered_size(),
            Command::Subscribe { filter, .. } | Command::Unsubscribe { filter, .. } => {
                filter.as_str().len()
            }
        };
        let bytes =
            u32::try_from(bytes).map_err(|_| ClientError::OutboundQueueFull { max: 256 })?;
        let permit = self
            .command_bytes
            .clone()
            .try_acquire_many_owned(bytes)
            .map_err(|_| ClientError::OutboundQueueFull { max: 256 })?;
        self.cmd_tx
            .send(QueuedCommand {
                command,
                _bytes: permit,
            })
            .await
            .map_err(|_| ClientError::ShuttingDown)
    }
}
