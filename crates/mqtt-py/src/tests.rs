//! FFI tests require Python; pure helper tests live in `mqtt-py-core`.

use crate::callback::parse_qos;
use crate::callback::{AnyError, to_runtime_err};
use mqtt_proto::qos::QoS as Q;
use std::error::Error;

mod connection_options;
mod stub_contract;

/// Invalid QoS retains the protocol error as its source.
#[test]
fn parse_qos_err_carries_proto_cause() {
    assert_eq!(parse_qos(0).ok(), Some(Q::AtMostOnce));
    assert_eq!(parse_qos(1).ok(), Some(Q::AtLeastOnce));
    assert_eq!(parse_qos(2).ok(), Some(Q::ExactlyOnce));
    // Only QoS 0/1/2 are valid.
    assert!(parse_qos(3).is_err(), "QoS=3 must be rejected");
    if let Err(e) = parse_qos(3) {
        assert!(e.to_string().contains("invalid qos 3"));
        assert!(
            e.source().is_some(),
            "QosParseErr must retain the ProtoError cause"
        );
    }
}

/// Runtime errors retain ordered Python `__cause__` links.
#[test]
fn runtime_err_carries_source_chain() {
    use pyo3::exceptions::PyRuntimeError;
    use pyo3::prelude::*;

    #[derive(Debug)]
    enum InnerErr {
        Boom,
    }
    impl std::fmt::Display for InnerErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("inner failure")
        }
    }
    impl std::error::Error for InnerErr {}

    #[derive(Debug)]
    enum OuterErr {
        Wrap(InnerErr),
    }
    impl std::fmt::Display for OuterErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("outer failure")
        }
    }
    impl std::error::Error for OuterErr {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            match self {
                OuterErr::Wrap(i) => Some(i),
            }
        }
    }

    let err: AnyError = OuterErr::Wrap(InnerErr::Boom).into();
    let pyerr = to_runtime_err(
        &mqtt_i18n::Localizer::new(mqtt_i18n::Language::English),
        err,
    );
    Python::attach(|py| {
        let cause = pyerr.value(py).getattr("__cause__");
        assert!(cause.is_ok(), "getattr __cause__ failed: {:?}", cause.err());
        let c = cause.ok();
        assert!(
            c.as_ref()
                .is_some_and(|c| c.is_instance_of::<PyRuntimeError>()),
            "the first source must be a RuntimeError"
        );
        assert_eq!(
            c.and_then(|c| c.str().ok()).map(|s| s.to_string()),
            Some("inner failure".to_string())
        );
    });
}

#[test]
fn initialization_timeout_and_closed_bridge_keep_runtime_error_category() {
    use mqtt_i18n::{Language, Localizer};
    use pyo3::{Python, exceptions::PyRuntimeError};
    use std::sync::mpsc::RecvTimeoutError;

    for (language, message) in [
        (Language::English, "connect timeout"),
        (Language::SimplifiedChinese, "连接超时"),
    ] {
        let localizer = Localizer::new(language);
        for failure in [RecvTimeoutError::Timeout, RecvTimeoutError::Disconnected] {
            let result = crate::localization::initialization(&localizer, Err(failure));
            assert!(result.is_err(), "initialization must fail");
            if let Err(exception) = result {
                Python::attach(|py| {
                    assert!(exception.is_instance_of::<PyRuntimeError>(py));
                    assert_eq!(exception.value(py).to_string(), message);
                    assert!(exception.cause(py).is_none());
                });
            }
        }
    }
}

#[test]
fn initialization_wait_success_does_not_stop_driver() {
    use crate::driver::wait_for_initialization;
    use crate::driver_control::DriverControl;
    use mqtt_i18n::{Language, Localizer};
    use pyo3::Python;
    use std::sync::mpsc;

    let (sender, receiver) = mpsc::channel();
    assert!(sender.send(Ok(())).is_ok());
    let (control, shutdown) = DriverControl::new();
    let localizer = Localizer::new(Language::English);

    let result =
        Python::attach(|py| wait_for_initialization(py, receiver, Some(1), &localizer, control));

    assert!(result.is_ok());
    assert!(!*shutdown.borrow());
}

#[test]
fn initialization_wait_driver_error_preserves_connection_error_and_stops() {
    use crate::driver::wait_for_initialization;
    use crate::driver_control::DriverControl;
    use mqtt_i18n::{Language, Localizer};
    use pyo3::{Python, exceptions::PyConnectionError};
    use std::sync::mpsc;

    let (sender, receiver) = mpsc::channel();
    assert!(
        sender
            .send(Err(std::io::Error::other("handshake failed").into()))
            .is_ok()
    );
    let (control, shutdown) = DriverControl::new();
    control.finish();
    let localizer = Localizer::new(Language::English);

    let result =
        Python::attach(|py| wait_for_initialization(py, receiver, Some(1), &localizer, control));

    assert!(result.is_err(), "driver error must fail initialization");
    if let Err(exception) = result {
        Python::attach(|py| {
            assert!(exception.is_instance_of::<PyConnectionError>(py));
            assert!(exception.value(py).to_string().contains("handshake failed"));
        });
    }
    assert!(*shutdown.borrow());
}

#[test]
fn initialization_wait_timeout_and_disconnect_map_runtime_error_and_stop() {
    use crate::driver::wait_for_initialization;
    use crate::driver_control::DriverControl;
    use mqtt_i18n::{Language, Localizer};
    use pyo3::{Python, exceptions::PyRuntimeError};
    use std::sync::mpsc;

    for (language, timeout_message) in [
        (Language::English, "connect timeout"),
        (Language::SimplifiedChinese, "连接超时"),
    ] {
        for disconnect in [false, true] {
            let (sender, receiver) = mpsc::channel();
            let sender = if disconnect {
                drop(sender);
                None
            } else {
                Some(sender)
            };
            let (control, shutdown) = DriverControl::new();
            control.finish();
            let localizer = Localizer::new(language);

            let result = Python::attach(|py| {
                wait_for_initialization(py, receiver, Some(0), &localizer, control)
            });

            assert!(
                result.is_err(),
                "timeout or closed channel must fail initialization"
            );
            if let Err(exception) = result {
                Python::attach(|py| {
                    assert!(exception.is_instance_of::<PyRuntimeError>(py));
                    assert_eq!(exception.value(py).to_string(), timeout_message);
                });
            }
            assert!(*shutdown.borrow());
            drop(sender);
        }
    }
}

#[test]
fn initialization_wait_without_timeout_waits_for_result() {
    use crate::driver::wait_for_initialization;
    use crate::driver_control::DriverControl;
    use mqtt_i18n::{Language, Localizer};
    use pyo3::Python;
    use std::{sync::mpsc, thread, time::Duration};

    let (sender, receiver) = mpsc::channel();
    let worker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        assert!(sender.send(Ok(())).is_ok());
    });
    let (control, _shutdown) = DriverControl::new();
    let localizer = Localizer::new(Language::English);

    let result =
        Python::attach(|py| wait_for_initialization(py, receiver, None, &localizer, control));

    assert!(worker.join().is_ok());
    assert!(result.is_ok());
}

#[test]
fn initialization_wait_releases_gil_during_receive() {
    use crate::driver::wait_for_initialization;
    use crate::driver_control::DriverControl;
    use mqtt_i18n::{Language, Localizer};
    use pyo3::Python;
    use std::{sync::mpsc, thread};

    let (sender, receiver) = mpsc::channel();
    let (control, _shutdown) = DriverControl::new();
    let localizer = Localizer::new(Language::English);

    let (result, worker) = Python::attach(|py| {
        let worker = thread::spawn(move || {
            Python::attach(|_| assert!(sender.send(Ok(())).is_ok()));
        });
        let result = wait_for_initialization(py, receiver, Some(2), &localizer, control);
        (result, worker)
    });

    assert!(worker.join().is_ok());
    assert!(result.is_ok());
}
