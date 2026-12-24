//! Online commands delegate without changing connection or reply ownership.

use super::super::command::Command;
use super::*;

pub(super) async fn handle_command(
    conn: &mut Connection,
    command: Command,
    event_tx: &EventSender,
    cfg: &ClientConfig,
    offline: &mut reconnect::Offline,
) -> bool {
    match command {
        Command::Publish {
            message: msg,
            reply,
        } => publish::publish(conn, msg, reply, event_tx, cfg, offline).await,
        Command::Subscribe {
            filter,
            options,
            reply,
        } => subscriptions::subscribe(conn, filter, options, reply, event_tx, cfg).await,
        Command::Unsubscribe { filter, reply } => {
            subscriptions::unsubscribe(conn, filter, reply, event_tx).await
        }
    }
}
