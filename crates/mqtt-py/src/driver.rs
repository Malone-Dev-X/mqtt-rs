//! Both Python clients share one bounded event pump and an independent shutdown path.

use crate::callback::AnyError;
use crate::callback_worker::{Callback, Slot, Worker};
use crate::command::PycCommand;
use crate::driver_control::DriverControl;
use crate::events::PyEvent;
use mqtt_client::{Client as EngineClient, ClientConfig, ClientEvent};
use mqtt_i18n::Localizer;
use mqtt_py_core::lock_or_recover;
use pyo3::{PyResult, Python};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc as tokio_mpsc, watch};

pub(crate) struct Context {
    pub(crate) events: Option<crate::queue::AsyncSender<PyEvent>>,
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

/// One-shot initialization result awaited by either the sync or async bridge.
pub(crate) struct Initialization {
    state: Mutex<InitState>,
    done: watch::Sender<bool>,
    cv: Condvar,
}

struct InitState {
    result: Option<Result<(), AnyError>>,
    closed: bool,
}

impl Initialization {
    pub(crate) fn new() -> Arc<Self> {
        let (done, _) = watch::channel(false);
        Arc::new(Self {
            state: Mutex::new(InitState {
                result: None,
                closed: false,
            }),
            done,
            cv: Condvar::new(),
        })
    }

    pub(crate) fn complete(&self, result: Result<(), AnyError>) {
        lock_or_recover(&self.state).result = Some(result);
        self.done.send_replace(true);
        self.cv.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn close(&self) {
        lock_or_recover(&self.state).closed = true;
        self.done.send_replace(true);
        self.cv.notify_all();
    }

    fn take_result(&self) -> Result<Result<(), AnyError>, mpsc::RecvTimeoutError> {
        let mut state = lock_or_recover(&self.state);
        if let Some(result) = state.result.take() {
            Ok(result)
        } else {
            Err(mpsc::RecvTimeoutError::Disconnected)
        }
    }

    fn wait_blocking(
        &self,
        timeout: Option<u64>,
    ) -> Result<Result<(), AnyError>, mpsc::RecvTimeoutError> {
        let deadline = timeout.map(|seconds| Instant::now() + Duration::from_secs(seconds));
        let mut state = lock_or_recover(&self.state);
        loop {
            if state.result.is_some() || state.closed {
                drop(state);
                return self.take_result();
            }
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(mpsc::RecvTimeoutError::Timeout);
                }
                let (guard, waited) = self
                    .cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|error| error.into_inner());
                state = guard;
                if state.result.is_none() && !state.closed && waited.timed_out() {
                    return Err(mpsc::RecvTimeoutError::Timeout);
                }
            } else {
                state = self
                    .cv
                    .wait(state)
                    .unwrap_or_else(|error| error.into_inner());
            }
        }
    }

    pub(crate) async fn wait_async(
        &self,
        timeout: Option<u64>,
    ) -> Result<Result<(), AnyError>, mpsc::RecvTimeoutError> {
        if lock_or_recover(&self.state).result.is_some() || lock_or_recover(&self.state).closed {
            return self.take_result();
        }
        let mut done = self.done.subscribe();
        let wait = async {
            loop {
                if *done.borrow_and_update() {
                    break;
                }
                if done.changed().await.is_err() {
                    return Err(mpsc::RecvTimeoutError::Disconnected);
                }
            }
            self.take_result()
        };
        match timeout {
            Some(seconds) => crate::async_util::timeout(Duration::from_secs(seconds), wait)
                .await
                .ok_or(mpsc::RecvTimeoutError::Timeout)?,
            None => wait.await,
        }
    }
}

pub(crate) fn wait_for_initialization(
    py: Python<'_>,
    initialized: Arc<Initialization>,
    timeout: Option<u64>,
    localizer: &Localizer,
    control: DriverControl,
) -> PyResult<()> {
    let result = py.detach(move || initialized.wait_blocking(timeout));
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
) -> std::io::Result<Arc<Initialization>> {
    let initialized = Initialization::new();
    let driver_init = Arc::clone(&initialized);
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
                                driver_init.complete(Ok(()));
                                tokio::select! {
                                    biased;
                                    _ = shutdown.changed() => {},
                                    _ = pump(events, commands, &engine, &context) => {},
                                }
                                engine.disconnect().await;
                            }
                            Err(error) => {
                                driver_init.complete(Err(error.into()));
                            }
                        }
                    });
                    runtime.shutdown_timeout(Duration::from_secs(1));
                }
                Err(error) => {
                    driver_init.complete(Err(error.into()));
                }
            }
            if let Some(shared) = &context.shared {
                *lock_or_recover(&shared.stop) = true;
                shared.stop_cv.notify_all();
            }
            drop(context);
            control.finish();
        })?;
    Ok(initialized)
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
        _ => true,
    }
}
