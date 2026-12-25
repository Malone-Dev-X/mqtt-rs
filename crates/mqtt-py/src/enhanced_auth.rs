//! Keep Python exceptions and authentication material inside the callback boundary.

use bytes::Bytes;
use mqtt_client::{AuthSession, ClientError, EnhancedAuth};
use mqtt_i18n::Localizer;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::connection_options::ConnectionOptions;

impl ConnectionOptions {
    pub(crate) fn set_enhanced_auth(
        &mut self,
        localizer: &Localizer,
        method: String,
        factory: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if !factory.is_callable() {
            return Err(PyTypeError::new_err(
                localizer.text("py-invalid-auth-factory"),
            ));
        }
        if method.is_empty()
            || mqtt_proto::validate::validate_utf8_string(method.as_bytes()).is_err()
        {
            return Err(PyValueError::new_err(
                localizer.text("py-invalid-auth-method"),
            ));
        }
        let factory = factory.unbind();
        self.enhanced_auth = Some(EnhancedAuth::new(method, move || {
            // The Rust factory is infallible; report factory failures through initial_data.
            Box::new(Session(Python::attach(|py| factory.call0(py).ok())))
        }));
        Ok(())
    }
}

struct Session(Option<Py<PyAny>>);

fn failed() -> ClientError {
    ClientError::Connect("enhanced authentication failed".into())
}

impl Session {
    fn bind<'py>(&'py self, py: Python<'py>) -> Result<&'py Bound<'py, PyAny>, ClientError> {
        Ok(self.0.as_ref().ok_or_else(failed)?.bind(py))
    }

    fn bytes(result: PyResult<Bound<'_, PyAny>>) -> Result<Bytes, ClientError> {
        let value = result.map_err(|_| failed())?;
        let data = value.cast::<PyBytes>().map_err(|_| failed())?.as_bytes();
        if data.len() > usize::from(u16::MAX) {
            return Err(failed());
        }
        Ok(Bytes::copy_from_slice(data))
    }
}

impl AuthSession for Session {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        Python::attach(|py| Self::bytes(self.bind(py)?.call_method0("initial_data")))
    }

    fn respond(&mut self, challenge: &[u8]) -> Result<Bytes, ClientError> {
        Python::attach(|py| {
            Self::bytes(
                self.bind(py)?
                    .call_method1("respond", (PyBytes::new(py, challenge),)),
            )
        })
    }

    fn finish(&mut self, data: &[u8]) -> Result<(), ClientError> {
        Python::attach(|py| {
            self.bind(py)?
                .call_method1("finish", (PyBytes::new(py, data),))
                .map_err(|_| failed())?;
            Ok(())
        })
    }
}
