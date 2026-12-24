use std::error::Error;

use super::*;

fn contains_source<T: Error + 'static>(error: &BrokerError) -> bool {
    let mut source = error.source();
    while let Some(current) = source {
        if current.downcast_ref::<T>().is_some() {
            return true;
        }
        source = current.source();
    }
    false
}

#[test]
fn typed_broker_errors_preserve_category_and_original_sources() {
    let store = BrokerError::Store(BrokerStoreError::Backend(Box::new(std::io::Error::other(
        "backend failure",
    ))));
    assert!(contains_source::<std::io::Error>(&store));

    let transport = BrokerError::from(mqtt_transport::TransportError::Io(std::io::Error::other(
        "transport failure",
    )));
    assert!(contains_source::<mqtt_transport::TransportError>(
        &transport
    ));
    assert!(contains_source::<std::io::Error>(&transport));
}

#[test]
fn builder_reports_the_missing_dependency() {
    assert!(matches!(
        crate::BrokerShared::builder(crate::BrokerConfig::default()).build(),
        Err(BrokerError::Builder(BrokerBuilderError::MissingRouter))
    ));
}
