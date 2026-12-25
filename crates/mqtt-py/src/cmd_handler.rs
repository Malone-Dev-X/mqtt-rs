//! Execute synchronous and asynchronous client commands on the background engine.

use mqtt_client::Client as EngineClient;

use crate::callback::parse_qos;
use crate::command::PycCommand;
use mqtt_py_core::build_props;

/// Handle one command without rendering domain errors.
pub(crate) async fn handle_cmd(engine: &EngineClient, cmd: PycCommand) {
    match cmd {
        PycCommand::Reauthenticate { reply } => {
            // Keep servicing commands and events even if the Python waiter is cancelled.
            let engine = engine.clone();
            tokio::spawn(async move {
                reply.send(engine.reauthenticate().await.map_err(Into::into));
            });
        }
        PycCommand::Subscribe {
            filter,
            options,
            reply,
        } => {
            // Drain events while awaiting SUBACK so retained messages cannot fill the queue.
            let engine = engine.clone();
            tokio::spawn(async move {
                let r = engine
                    .subscribe_with_options(filter, options)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.into());
                if let Some(rt) = reply {
                    rt.send(r);
                }
            });
        }
        PycCommand::Unsubscribe { filter, reply } => {
            let r = engine.unsubscribe(filter).await.map_err(|e| e.into());
            if let Some(rt) = reply {
                rt.send(r);
            }
        }
        PycCommand::Publish {
            topic,
            payload,
            qos,
            retain,
            props,
            reply,
        } => {
            let q = parse_qos(qos);
            let r = match q {
                Ok(q) => engine
                    .publish_properties(topic, payload, q, retain, build_props(&props))
                    .await
                    .map_err(|e| e.into()),
                Err(e) => Err(e.into()),
            };
            if let Some(rt) = reply {
                rt.send(r);
            }
        }
    }
}
