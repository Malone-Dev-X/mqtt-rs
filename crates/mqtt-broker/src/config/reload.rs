//! Startup-only broker settings that hot reload must keep unchanged.

use super::broker::BrokerConfig;
use super::otlp::OtlpConfig;

impl BrokerConfig {
    /// Return whether two configurations agree on all startup-only fields.
    ///
    /// Authentication, ACL, and TLS security fields are reloadable and intentionally
    /// ignored. Exhaustive destructuring makes a new configuration field a compile-time
    /// prompt to classify it as reloadable or fixed.
    pub(crate) fn fixed_reload_settings_match(&self, candidate: &Self) -> bool {
        let Self {
            // Reloadable security policy.
            tls_cert: _,
            tls_key: _,
            tls_client_ca: _,
            require_auth: _,
            auth_file: _,
            acl_file: _,
            listener_security: _,
            // Fixed runtime and startup settings.
            listeners,
            max_clients,
            max_pending_connections,
            outbound_queue,
            max_outbound_entries,
            outbound_queue_max_bytes,
            offline_queue_max_entries,
            offline_queue_max_bytes,
            will_outbox_max_entries,
            will_outbox_max_bytes,
            retained_max_entries,
            retained_max_bytes,
            overflow_policy,
            connect_timeout,
            max_packet_size,
            receive_maximum,
            topic_alias_max,
            max_subscriptions,
            expiry_sweep_interval,
            worker_threads,
            store_backend,
            publish_rate_limit_per_conn,
            publish_rate_limit_global,
            ops_listen,
            ops_auth_token_file,
            ops_tls_cert,
            ops_tls_key,
            otlp,
            allow_insecure_listener,
        } = self;

        listeners == &candidate.listeners
            && max_clients == &candidate.max_clients
            && max_pending_connections == &candidate.max_pending_connections
            && outbound_queue == &candidate.outbound_queue
            && max_outbound_entries == &candidate.max_outbound_entries
            && outbound_queue_max_bytes == &candidate.outbound_queue_max_bytes
            && offline_queue_max_entries == &candidate.offline_queue_max_entries
            && offline_queue_max_bytes == &candidate.offline_queue_max_bytes
            && will_outbox_max_entries == &candidate.will_outbox_max_entries
            && will_outbox_max_bytes == &candidate.will_outbox_max_bytes
            && retained_max_entries == &candidate.retained_max_entries
            && retained_max_bytes == &candidate.retained_max_bytes
            && overflow_policy == &candidate.overflow_policy
            && connect_timeout == &candidate.connect_timeout
            && max_packet_size == &candidate.max_packet_size
            && receive_maximum == &candidate.receive_maximum
            && topic_alias_max == &candidate.topic_alias_max
            && max_subscriptions == &candidate.max_subscriptions
            && expiry_sweep_interval == &candidate.expiry_sweep_interval
            && worker_threads == &candidate.worker_threads
            && store_backend == &candidate.store_backend
            && publish_rate_limit_per_conn == &candidate.publish_rate_limit_per_conn
            && publish_rate_limit_global == &candidate.publish_rate_limit_global
            && ops_listen == &candidate.ops_listen
            && ops_auth_token_file == &candidate.ops_auth_token_file
            && ops_tls_cert == &candidate.ops_tls_cert
            && ops_tls_key == &candidate.ops_tls_key
            && same_otlp(otlp, &candidate.otlp)
            && allow_insecure_listener == &candidate.allow_insecure_listener
    }
}

fn same_otlp(left: &Option<OtlpConfig>, right: &Option<OtlpConfig>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            left.endpoint == right.endpoint
                && left.service_name == right.service_name
                && left.metrics == right.metrics
                && left.logs == right.logs
                && left.traces == right.traces
                && left.export_interval == right.export_interval
                && left.timeout == right.timeout
                && left.headers == right.headers
                && left.tls_ca == right.tls_ca
        }
        _ => false,
    }
}
