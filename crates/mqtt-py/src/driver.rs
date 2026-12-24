//! Both Python clients share one bounded event pump and an independent shutdown path.

use crate::callback::AnyError;
use crate::callback_worker::{Callback, Slot, Worker};
use crate::command::PycCommand;
use crate::driver_control::DriverControl;
use crate::events::PyEvent;
use mqtt_client::{Client as EngineClient, ClientConfig, ClientEvent};
use mqtt_i18n::Localizer;
use pyo3::{PyResult, Python};
use std::sync::{Arc, mpsc};
use tokio::sync::{mpsc as tokio_mpsc, watch};

pub(crate) struct Context {
    pub(crate) events: Option<crate::queue::Sender<PyEvent>>,
    pub(crate) on_message: Option<Slot>,
    pub(crate) on_connect: Slot,
    pub(crate) on_publish: Slot,
    pub(crate) on_disconnect: Slot,
    pub(crate) on_log: Slot,
    pub(crate) localizer: Localizer,
    pub(crate) shared: Option<Arc<crate::shared::Shared>>,
    /// Serial callback worker owned by the client and shared with command bridges.
    pub(crate) worker: Arc<Worker>,
}

pub(crate) fn wait_for_initialization(
    py: Python<'_>,
    initialized: mpsc::Receiver<Result<(), AnyError>>,
    timeout: Option<u64>,
    localizer: &Localizer,
    control: DriverControl,
) -> PyResult<()> {
    let result = py.detach(move || match timeout {
        Some(seconds) => initialized.recv_timeout(std::time::Duration::from_secs(seconds)),
        None => initialized
            .recv()
            .map_err(|_| mpsc::RecvTimeoutError::Disconnected),
    });
    let result = crate::localization::initialization(localizer, result);
    if result.is_err() {
        py.detach(move || control.stop());
    }
    result
}

pub(crate) fn start(
    config: ClientConfig,
    commands: tokio_mpsc::Receiver<PycCommand>,
    context: Context,
    control: DriverControl,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<mpsc::Receiver<Result<(), AnyError>>> {
    let (initialized, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .name("mqtt-rs-loop".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build();
            match runtime {
                Ok(runtime) => {
                    runtime.block_on(async {
                        match EngineClient::connect(config).await {
                            Ok((engine, events)) => {
                                let _ = initialized.send(Ok(()));
                                tokio::select! {
                                    biased;
                                    _ = shutdown.changed() => {},
                                    _ = pump(events, commands, &engine, &context) => {},
                                }
                                engine.disconnect().await;
                            }
                            Err(error) => {
                                let _ = initialized.send(Err(error.into()));
                            }
                        }
                    });
                    runtime.shutdown_timeout(std::time::Duration::from_secs(1));
                }
                Err(error) => {
                    let _ = initialized.send(Err(error.into()));
                }
            }
            if let Some(shared) = &context.shared {
                *mqtt_py_core::lock_or_recover(&shared.stop) = true;
                shared.stop_cv.notify_all();
            }
            drop(context);
            control.finish();
        })?;
    Ok(receiver)
}

async fn pump(
    mut events: mqtt_client::EventReceiver,
    mut commands: tokio_mpsc::Receiver<PycCommand>,
    engine: &EngineClient,
    context: &Context,
) {
    let callbacks = &context.worker;
    let command_loop = async {
        while let Some(command) = commands.recv().await {
            crate::cmd_handler::handle_cmd(engine, command).await;
        }
    };
    tokio::pin!(command_loop);
    loop {
        tokio::select! {
            event = events.recv() => {
                let Some(event) = event else { break; };
                if !deliver(event, context, callbacks) { break; }
            }
            _ = &mut command_loop => break,
        }
    }
}

fn deliver(event: ClientEvent, context: &Context, callbacks: &Worker) -> bool {
    match event {
        ClientEvent::Connected => {
            callbacks.send(Callback::Connect(context.on_connect.clone()))
                && callbacks.send(Callback::Log(
                    context.on_log.clone(),
                    "INFO",
                    context.localizer.text("py-connected"),
                ))
        }
        ClientEvent::Message(message) => {
            if let Some(events) = &context.events {
                let bytes = message.buffered_size();
                events.send(PyEvent::Message(message), bytes)
            } else if let Some(slot) = &context.on_message {
                callbacks.send(Callback::Message(slot.clone(), message))
            } else {
                true
            }
        }
        ClientEvent::ConnectFailed(failure) => {
            context.events.as_ref().is_none_or(|events| {
                events.send(PyEvent::Disconnected, core::mem::size_of::<PyEvent>())
            }) && callbacks.send(Callback::Disconnect(context.on_disconnect.clone()))
                && callbacks.send(Callback::Log(
                    context.on_log.clone(),
                    "ERROR",
                    failure.detail,
                ))
        }
        ClientEvent::Disconnected { .. } => {
            context.events.as_ref().is_none_or(|events| {
                events.send(PyEvent::Disconnected, core::mem::size_of::<PyEvent>())
            }) && callbacks.send(Callback::Disconnect(context.on_disconnect.clone()))
                && callbacks.send(Callback::Log(
                    context.on_log.clone(),
                    "WARN",
                    context.localizer.text("py-disconnected"),
                ))
        }
        ClientEvent::Published { message, .. } => {
            callbacks.send(Callback::Publish(context.on_publish.clone(), message))
        }
        ClientEvent::PublishRejected {
            reason,
            reason_string,
            ..
        } => callbacks.send(Callback::Log(
            context.on_log.clone(),
            "ERROR",
            crate::diagnostics::publish_rejected(
                &context.localizer,
                reason,
                reason_string.as_deref(),
            ),
        )),
    }
}
